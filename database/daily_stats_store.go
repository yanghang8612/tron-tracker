package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"sync"
	"time"

	"gorm.io/gorm"

	"tron-tracker/database/models"
)

const dailyStatsQueryTimeoutMS = 300000

// withCancelableConn checks out a dedicated MySQL connection for ctx, monitors
// ctx.Done() to issue KILL QUERY on that connection's server thread ID, and
// closes the connection only after the killer goroutine has exited.
func withCancelableConn(ctx context.Context, gdb *gorm.DB, fn func(conn *sql.Conn) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		return err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return err
	}
	// Registered first so conn.Close runs after killWG.Wait(), preventing MySQL
	// from recycling connID to another session before KILL QUERY finishes.
	defer conn.Close()

	var connID uint64
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connID); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}

	if ctx.Done() != nil {
		done := make(chan struct{})
		var killWG sync.WaitGroup
		killWG.Add(1)
		go func() {
			defer killWG.Done()
			select {
			case <-done:
				return
			case <-ctx.Done():
				killCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, _ = sqlDB.ExecContext(killCtx, "KILL QUERY ?", connID)
			}
		}()
		defer func() {
			close(done)
			killWG.Wait()
		}()
	}

	if err := fn(conn); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

// Aggregated daily statistics pushed down to MySQL. These back the
// /token_amount_stats, /type_fee_stats and /addr_activity_stats endpoints and
// replace ad-hoc /q raw queries with the same semantics. Every method operates
// on a single UTC day table and returns aggregate rows only — the per-day
// transaction tables are never streamed into Go memory.
//
// Amount sums: amount is a decimal string in a uint256 domain — up to 78
// digits (production holds real uint256-max rows, 77 digits), beyond
// DECIMAL's 65-digit ceiling, where CAST saturates to all-nines and one row
// poisons the whole sum. Every SUM therefore clamps via
// IF(amount = '' OR amount = '<nil>' OR LENGTH(amount) > 65, '0', amount)
// cast to DECIMAL(65,0): malformed or overflow-range amounts count as zero
// toward the sum while the row still counts toward tx_count/fee. The same
// guard (with a tighter uint64 bound) is the established pattern in the
// top-delegate queries.

// TokenAmountBucket is one LENGTH(amount) bucket of a token's transfers for one
// day. digit_len N (N>=2) covers raw amounts in [10^(N-1), 10^N); digit_len 1
// covers 0-9. Amount is a decimal string: a full-day SUM over CAST(amount AS
// DECIMAL) can exceed comfortable JSON integer range.
type TokenAmountBucket struct {
	DigitLen    int    `json:"digit_len"`
	TxCount     int64  `json:"tx_count"`
	Fee         int64  `json:"fee"`
	StakeEnergy int64  `json:"stake_energy"`
	Amount      string `json:"amount"`
}

// GetTokenAmountBucketsByDate groups one day's transfers of the given token
// contract by LENGTH(amount), returning per-bucket count, burned fee (sun),
// stake-covered energy (energy_usage + energy_origin_usage) and raw amount sum.
// Mirrors the per-bucket token statistic filters (statistic.go USDTStats.Add):
// TriggerSmartContract only (type 31 and its +100 energy variant), non-empty
// sender, successful result only — failed calls transfer nothing, and
// excluding them keeps these buckets reconcilable with the existing
// transfer-distribution statistic.
func (db *RawDB) GetTokenAmountBucketsByDate(ctx context.Context, date time.Time, tokenAddr string) ([]TokenAmountBucket, error) {
	day := date.Format("060102")
	buckets := make([]TokenAmountBucket, 0)
	if db.isDailySummaryComplete(ctx, day) {
		err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
			rows, err := conn.QueryContext(ctx, `
				SELECT digit_len, tx_count, fee, stake_energy, CAST(amount AS CHAR)
				FROM daily_token_amount_buckets
				WHERE tx_date = ? AND token = ?
				ORDER BY digit_len ASC`, day, tokenAddr)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var b TokenAmountBucket
				if err := rows.Scan(&b.DigitLen, &b.TxCount, &b.Fee, &b.StakeEnergy, &b.Amount); err != nil {
					return err
				}
				buckets = append(buckets, b)
			}
			return rows.Err()
		})
		return buckets, err
	}

	table := "transactions_" + day
	query := fmt.Sprintf(`
		SELECT /*+ MAX_EXECUTION_TIME(%d) */
		       COALESCE(LENGTH(amount), 0)                               AS digit_len,
		       COUNT(*)                                                  AS tx_count,
		       COALESCE(SUM(fee), 0)                                     AS fee,
		       COALESCE(SUM(energy_usage + energy_origin_usage), 0)      AS stake_energy,
		       CAST(COALESCE(SUM(CAST(IF(amount = '' OR amount = '<nil>' OR LENGTH(amount) > 65, '0', amount) AS DECIMAL(65,0))), 0) AS CHAR) AS amount
		FROM %s
		WHERE name = ? AND type IN (31, 131) AND from_addr <> '' AND result = 1
		GROUP BY LENGTH(amount)
		ORDER BY digit_len`, dailyStatsQueryTimeoutMS, table)
	err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, query, tokenAddr)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var b TokenAmountBucket
			if err := rows.Scan(&b.DigitLen, &b.TxCount, &b.Fee, &b.StakeEnergy, &b.Amount); err != nil {
				return err
			}
			buckets = append(buckets, b)
		}
		return rows.Err()
	})
	return buckets, err
}

// TypeFeeStat is one transaction-type row of a day's fee breakdown. Type is the
// raw stored code (energy-resource variants carry base+100, e.g. 131 for 31);
// callers merge by type%100 when rendering.
type TypeFeeStat struct {
	Type    int   `json:"type"`
	TxCount int64 `json:"tx_count"`
	Fee     int64 `json:"fee"`
}

// GetTypeFeeStatsByDate groups one day's transaction table by type, returning
// per-type count and burned fee (sun). Synthesized transfer rows (type 255,
// models.TransferType) are excluded — their fee duplicates the originating
// transaction's, and 255%100 would masquerade as type 55; this mirrors the
// `type <> 255` scan in flushDailyStats, so the per-type fee sum stays
// reconcilable with total_statistics. Failed transactions are deliberately
// kept: their fee is genuinely burned and total_statistics counts them too.
func (db *RawDB) GetTypeFeeStatsByDate(ctx context.Context, date time.Time) ([]TypeFeeStat, error) {
	day := date.Format("060102")
	stats := make([]TypeFeeStat, 0)
	if db.isDailySummaryComplete(ctx, day) {
		err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
			rows, err := conn.QueryContext(ctx, `
				SELECT tx_type, tx_count, fee
				FROM daily_type_fee_stats
				WHERE tx_date = ?
				ORDER BY tx_type ASC`, day)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var s TypeFeeStat
				if err := rows.Scan(&s.Type, &s.TxCount, &s.Fee); err != nil {
					return err
				}
				stats = append(stats, s)
			}
			return rows.Err()
		})
		return stats, err
	}

	table := "transactions_" + day
	// Grouping all types needs fee from each matching transaction row.
	// Scanning the non-covering type index repeatedly fetches clustered pages;
	// a primary-key scan reads them once, including on compressed cold tables.
	query := fmt.Sprintf(`
		SELECT /*+ MAX_EXECUTION_TIME(%d) */
		       type, COUNT(*) AS tx_count, COALESCE(SUM(fee), 0) AS fee
		FROM %s FORCE INDEX (PRIMARY)
		WHERE type <> %d
		GROUP BY type
		ORDER BY type`, dailyStatsQueryTimeoutMS, table, models.TransferType)
	err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var s TypeFeeStat
			if err := rows.Scan(&s.Type, &s.TxCount, &s.Fee); err != nil {
				return err
			}
			stats = append(stats, s)
		}
		return rows.Err()
	})
	return stats, err
}

// AddrActivityStat is one day's address-activity scalar set.
type AddrActivityStat struct {
	FromAddrCount      int64  `json:"from_addr_count"`
	AddrTxMedian       int64  `json:"addr_tx_median"`
	ChargerActiveCount int64  `json:"charger_active_count"`
	TrxTransferCount   int64  `json:"trx_transfer_count"`
	TrxAmount          string `json:"trx_amount"`
}

// GetAddrActivityByDate computes one day's address-activity scalars:
//   - from_addr_count: distinct originating addresses (from_stats rows)
//   - addr_tx_median: exact median of per-address daily tx counts
//     (ORDER BY tx_total OFFSET n/2 — n is in the millions, so this stays in SQL)
//   - charger_active_count: distinct active addresses known as exchange
//     chargers (fake chargers excluded)
//   - trx_transfer_count / trx_amount: native TRX transfers (type 1) count and
//     raw sun sum (decimal string)
func (db *RawDB) GetAddrActivityByDate(ctx context.Context, date time.Time) (*AddrActivityStat, error) {
	day := date.Format("060102")
	stat := &AddrActivityStat{}
	if db.isDailySummaryComplete(ctx, day) {
		err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
			return conn.QueryRowContext(ctx, `
				SELECT from_addr_count, addr_tx_median, charger_active_count, trx_transfer_count, CAST(trx_amount AS CHAR)
				FROM daily_addr_activity_stats
				WHERE tx_date = ?`, day).
				Scan(&stat.FromAddrCount, &stat.AddrTxMedian, &stat.ChargerActiveCount, &stat.TrxTransferCount, &stat.TrxAmount)
		})
		if err != nil {
			return nil, err
		}
		return stat, nil
	}

	fromStats := "from_stats_" + day
	txTable := "transactions_" + day

	err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		qCount := fmt.Sprintf(
			`SELECT /*+ MAX_EXECUTION_TIME(%d) */ COUNT(*) FROM %s WHERE address <> 'total'`,
			dailyStatsQueryTimeoutMS, fromStats)
		if err := conn.QueryRowContext(ctx, qCount).Scan(&stat.FromAddrCount); err != nil {
			return err
		}

		if stat.FromAddrCount > 0 {
			// Lower median: OFFSET (n-1)/2 picks the smaller middle element on even
			// n, keeping the value an integer an address actually has (an arithmetic
			// mean of the two middles would be fractional and match no address).
			qMedian := fmt.Sprintf(
				`SELECT /*+ MAX_EXECUTION_TIME(%d) */ tx_total FROM %s WHERE address <> 'total' ORDER BY tx_total LIMIT 1 OFFSET %d`,
				dailyStatsQueryTimeoutMS, fromStats, (stat.FromAddrCount-1)/2)
			if err := conn.QueryRowContext(ctx, qMedian).Scan(&stat.AddrTxMedian); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}

		if db.chargerStore != nil {
			qAddrs := fmt.Sprintf(
				`SELECT /*+ MAX_EXECUTION_TIME(%d) */ COALESCE(address, '') FROM %s FORCE INDEX (PRIMARY) WHERE address <> 'total'`,
				dailyStatsQueryTimeoutMS, fromStats)
			rows, err := conn.QueryContext(ctx, qAddrs)
			if err != nil {
				return err
			}
			defer rows.Close()

			const cancelCheckMask = 0xfff
			var addr string
			for i := 0; rows.Next(); i++ {
				if i&cancelCheckMask == 0 && ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
				if err := rows.Scan(&addr); err != nil {
					return err
				}
				if _, ok := db.chargerStore.Lookup(addr); ok {
					stat.ChargerActiveCount++
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}
		} else {
			qCharger := fmt.Sprintf(`
				SELECT /*+ MAX_EXECUTION_TIME(%d) */ COUNT(DISTINCT f.address)
				FROM %s f JOIN chargers c ON f.address = c.address
				WHERE f.address <> 'total' AND (c.is_fake = 0 OR c.is_fake IS NULL)`,
				dailyStatsQueryTimeoutMS, fromStats)
			if err := conn.QueryRowContext(ctx, qCharger).Scan(&stat.ChargerActiveCount); err != nil {
				return err
			}
		}

		// result = 1: failed transfers move no TRX, so counting them would
		// overstate both the transfer count and the amount.
		qTRX := fmt.Sprintf(`
			SELECT /*+ MAX_EXECUTION_TIME(%d) */
			       COUNT(*) AS trx_transfer_count,
			       CAST(COALESCE(SUM(CAST(IF(amount = '' OR amount = '<nil>' OR LENGTH(amount) > 65, '0', amount) AS DECIMAL(65,0))), 0) AS CHAR) AS trx_amount
			FROM %s WHERE type = 1 AND result = 1`,
			dailyStatsQueryTimeoutMS, txTable)
		return conn.QueryRowContext(ctx, qTRX).Scan(&stat.TrxTransferCount, &stat.TrxAmount)
	})
	if err != nil {
		return nil, err
	}
	return stat, nil
}

// CollectEnergyProvider is one (exchange, provider) row of a day's energy
// delegation inflow to exchange charger addresses. DelegatedAmount is raw sun
// as a decimal string (per-provider daily sums exceed comfortable JSON ints).
type CollectEnergyProvider struct {
	Exchange        string `json:"exchange"`
	Provider        string `json:"provider"`
	TxCount         int64  `json:"tx_count"`
	DelegatedAmount string `json:"delegated_amount"`
}

func parseClampedAmount(dst *big.Int, s string) bool {
	if s == "" || s == "<nil>" || len(s) > 65 {
		return false
	}
	_, ok := dst.SetString(s, 10)
	return ok
}

type providerKey struct {
	exchange string
	provider string
}

type providerAccum struct {
	txCount int64
	amount  *big.Int
}

type collectEnergyProviderAggregator struct {
	lookup  func(addr string) (string, bool)
	buckets map[providerKey]*providerAccum
	scratch big.Int
}

func newCollectEnergyProviderAggregator(lookup func(addr string) (string, bool)) *collectEnergyProviderAggregator {
	return &collectEnergyProviderAggregator{
		lookup:  lookup,
		buckets: make(map[providerKey]*providerAccum),
	}
}

func (a *collectEnergyProviderAggregator) add(ownerAddr, toAddr, amountStr string) {
	exchange, ok := a.lookup(toAddr)
	if !ok {
		return
	}
	k := providerKey{exchange: exchange, provider: ownerAddr}
	acc := a.buckets[k]
	if acc == nil {
		acc = &providerAccum{amount: new(big.Int)}
		a.buckets[k] = acc
	}
	acc.txCount++
	if parseClampedAmount(&a.scratch, amountStr) {
		acc.amount.Add(acc.amount, &a.scratch)
	}
}

func (a *collectEnergyProviderAggregator) results() []CollectEnergyProvider {
	type entry struct {
		key providerKey
		acc *providerAccum
	}
	entries := make([]entry, 0, len(a.buckets))
	for k, acc := range a.buckets {
		entries = append(entries, entry{key: k, acc: acc})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].key.exchange != entries[j].key.exchange {
			return entries[i].key.exchange < entries[j].key.exchange
		}
		if cmp := entries[i].acc.amount.Cmp(entries[j].acc.amount); cmp != 0 {
			return cmp > 0
		}
		return entries[i].key.provider < entries[j].key.provider
	})
	out := make([]CollectEnergyProvider, len(entries))
	for i, e := range entries {
		out[i] = CollectEnergyProvider{
			Exchange:        e.key.exchange,
			Provider:        e.key.provider,
			TxCount:         e.acc.txCount,
			DelegatedAmount: e.acc.amount.String(),
		}
	}
	return out
}

// GetCollectEnergyProvidersByDate aggregates one day's ENERGY resource
// delegations (type 157, provider in owner_addr, successful only) that target
// known exchange charger addresses (fake chargers excluded), grouped by
// exchange and provider. This answers "who supplies the energy behind each
// exchange's collect sweeps": chargers hold no stake of their own, so collect
// energy arrives almost entirely through these just-in-time delegations.
//
// When ChargerStore is available, the query reads only transactions_YYMMDD via
// a sequential primary-key scan and resolves chargers in memory, avoiding
// millions of random lookups against the ~47M-row chargers table.
func (db *RawDB) GetCollectEnergyProvidersByDate(ctx context.Context, date time.Time) ([]CollectEnergyProvider, error) {
	day := date.Format("060102")
	if db.isDailySummaryComplete(ctx, day) {
		providers := make([]CollectEnergyProvider, 0)
		err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
			rows, err := conn.QueryContext(ctx, `
				SELECT exchange, provider, tx_count, CAST(delegated_amount AS CHAR)
				FROM daily_collect_energy_providers
				WHERE tx_date = ?
				ORDER BY exchange ASC, delegated_amount DESC, provider ASC`, day)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var p CollectEnergyProvider
				if err := rows.Scan(&p.Exchange, &p.Provider, &p.TxCount, &p.DelegatedAmount); err != nil {
					return err
				}
				providers = append(providers, p)
			}
			return rows.Err()
		})
		return providers, err
	}

	table := "transactions_" + day
	if db.chargerStore != nil {
		agg := newCollectEnergyProviderAggregator(db.chargerStore.Lookup)
		query := fmt.Sprintf(`
			SELECT /*+ MAX_EXECUTION_TIME(%d) */
			       COALESCE(owner_addr, ''),
			       COALESCE(to_addr, ''),
			       COALESCE(amount, '')
			FROM %s FORCE INDEX (PRIMARY)
			WHERE type = 157 AND result = 1`, dailyStatsQueryTimeoutMS, table)
		err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
			rows, err := conn.QueryContext(ctx, query)
			if err != nil {
				return err
			}
			defer rows.Close()

			const cancelCheckMask = 0xfff
			var ownerAddr, toAddr, amountStr string
			for i := 0; rows.Next(); i++ {
				if i&cancelCheckMask == 0 && ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
				if err := rows.Scan(&ownerAddr, &toAddr, &amountStr); err != nil {
					return err
				}
				agg.add(ownerAddr, toAddr, amountStr)
			}
			return rows.Err()
		})
		if err != nil {
			return nil, err
		}
		return agg.results(), nil
	}

	providers := make([]CollectEnergyProvider, 0)
	query := fmt.Sprintf(`
		SELECT /*+ MAX_EXECUTION_TIME(%d) */
		       c.exchange_name                                               AS exchange,
		       t.owner_addr                                                  AS provider,
		       COUNT(*)                                                      AS tx_count,
		       CAST(COALESCE(SUM(CAST(IF(t.amount = '' OR t.amount = '<nil>' OR LENGTH(t.amount) > 65, '0', t.amount) AS DECIMAL(65,0))), 0) AS CHAR) AS delegated_amount
		FROM %s t FORCE INDEX (idx_%s_type)
		JOIN chargers c ON t.to_addr = c.address
		WHERE t.type = 157 AND t.result = 1 AND (c.is_fake = 0 OR c.is_fake IS NULL)
		GROUP BY c.exchange_name, t.owner_addr
		ORDER BY exchange, SUM(CAST(IF(t.amount = '' OR t.amount = '<nil>' OR LENGTH(t.amount) > 65, '0', t.amount) AS DECIMAL(65,0))) DESC`,
		dailyStatsQueryTimeoutMS, table, table)
	err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var p CollectEnergyProvider
			if err := rows.Scan(&p.Exchange, &p.Provider, &p.TxCount, &p.DelegatedAmount); err != nil {
				return err
			}
			providers = append(providers, p)
		}
		return rows.Err()
	})
	return providers, err
}
