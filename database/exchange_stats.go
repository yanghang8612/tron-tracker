package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"gorm.io/gorm"

	"tron-tracker/common"
	"tron-tracker/database/models"
	modeltypes "tron-tracker/database/models/types"
)

// exchangeStatsRollingOffsets defines the lookback days (relative to the just-flushed
// anchor date) whose charger-dependent daily statistics are recomputed automatically.
//
// Exchange deposit addresses (chargers) are discovered only after they sweep funds
// to a known hot wallet, which frequently happens hours or days after the initial
// user deposit. Recomputing [D-7 .. D-1] daily keeps every day inside a 7-day
// weekly window aligned with all chargers discovered through the latest UTC midnight
// while staying strictly inside the 14-day uncompressed dynamic table window.
var exchangeStatsRollingOffsets = []int{1, 2, 3, 4, 5, 6, 7}

// rollingExchangeRefreshPace pauses briefly between consecutive historical days
// during rolling refresh to avoid starving live ingestion and evicting hot InnoDB
// buffer-pool pages. Overridden to 0 in tests.
var rollingExchangeRefreshPace = 2 * time.Second

type exchangeStatsRow struct {
	txType            uint8
	name              string
	ownerAddr         string
	fromAddr          string
	toAddr            string
	amountStr         string
	fee               int64
	energyTotal       int64
	energyFee         int64
	energyUsage       int64
	energyOriginUsage int64
	netUsage          int64
	netFee            int64
	result            uint8
}

type exchangeStatsAccumulator struct {
	date            string
	exchanges       map[string]string
	validTokens     map[string]string
	chargerLookup   func(string) (string, bool)
	stats           map[string]map[string]*models.ExchangeStatistic
	energyProviders *collectEnergyProviderAggregator
	txScratch       models.Transaction
	amountScratch   big.Int
}

func newCanonicalChargerLookup(exchanges map[string]string, raw func(string) (string, bool)) func(string) (string, bool) {
	if raw == nil {
		return func(string) (string, bool) { return "", false }
	}
	canonical := make(map[string]string, len(exchanges))
	for _, name := range exchanges {
		trimmed := common.TrimExchangeName(name)
		if trimmed == "" {
			continue
		}
		low := strings.ToLower(trimmed)
		if preferCanonicalExchangeName(trimmed, canonical[low]) {
			canonical[low] = trimmed
		}
	}
	return func(addr string) (string, bool) {
		// An address that has been promoted into db.exchanges must never also
		// be classified as a charger (e.g. preventing hot-to-hot rebalances
		// from being counted as Charge).
		if exName, isEx := exchanges[addr]; isEx && strings.TrimSpace(exName) != "" {
			return "", false
		}
		name, ok := raw(addr)
		if !ok {
			return "", false
		}
		trimmed := common.TrimExchangeName(name)
		if trimmed == "" {
			return "", false
		}
		if canon, found := canonical[strings.ToLower(trimmed)]; found {
			return canon, true
		}
		return trimmed, true
	}
}

func newExchangeStatsAccumulator(
	date string,
	exchanges map[string]string,
	validTokens map[string]string,
	chargerLookup func(string) (string, bool),
	includeEnergyProviders bool,
) *exchangeStatsAccumulator {
	lookup := newCanonicalChargerLookup(exchanges, chargerLookup)
	var energyAgg *collectEnergyProviderAggregator
	if includeEnergyProviders {
		energyAgg = newCollectEnergyProviderAggregator(lookup)
	}
	return &exchangeStatsAccumulator{
		date:            date,
		exchanges:       exchanges,
		validTokens:     validTokens,
		chargerLookup:   lookup,
		stats:           make(map[string]map[string]*models.ExchangeStatistic),
		energyProviders: energyAgg,
	}
}

func (a *exchangeStatsAccumulator) populateTx(r exchangeStatsRow) {
	var amt modeltypes.BigInt
	if v, ok := a.amountScratch.SetString(r.amountStr, 10); ok {
		amt = modeltypes.NewBigInt(v)
	}
	a.txScratch = models.Transaction{
		Type:              r.txType,
		Amount:            amt,
		Fee:               r.fee,
		EnergyTotal:       r.energyTotal,
		EnergyFee:         r.energyFee,
		EnergyUsage:       r.energyUsage,
		EnergyOriginUsage: r.energyOriginUsage,
		NetUsage:          r.netUsage,
		NetFee:            r.netFee,
	}
}

func (a *exchangeStatsAccumulator) add(r exchangeStatsRow) {
	if a.energyProviders != nil && r.txType == 157 && r.result == 1 {
		a.energyProviders.add(r.ownerAddr, r.toAddr, r.amountStr)
	}

	if len(r.fromAddr) == 0 || len(r.toAddr) == 0 {
		return
	}
	token, ok := a.validTokens[r.name]
	if !ok {
		return
	}

	chargerExchange, toIsCharger := a.chargerLookup(r.toAddr)
	if exchange, fromIsExchange := a.exchanges[r.fromAddr]; fromIsExchange {
		if !toIsCharger || !strings.EqualFold(chargerExchange, exchange) {
			a.populateTx(r)
			setExchangeStatsMap(a.stats, a.date, exchange, token)
			a.stats[exchange]["_"].AddWithdraw(&a.txScratch)
			a.stats[exchange][token].AddWithdraw(&a.txScratch)
			return
		}
	}

	if exchange, toIsExchange := a.exchanges[r.toAddr]; toIsExchange {
		if _, fromIsCharger := a.chargerLookup(r.fromAddr); fromIsCharger {
			a.populateTx(r)
			setExchangeStatsMap(a.stats, a.date, exchange, token)
			a.stats[exchange]["_"].AddCollect(&a.txScratch)
			a.stats[exchange][token].AddCollect(&a.txScratch)
			return
		}
	}

	if toIsCharger {
		a.populateTx(r)
		if a.txScratch.Amount.Length() < 6 {
			if (r.txType == 0 || r.txType == 1) && r.fee >= 1e6 {
				setExchangeStatsMap(a.stats, a.date, chargerExchange, "_")
				a.stats[chargerExchange]["_"].TotalFee += r.fee
				a.stats[chargerExchange]["_"].ActivationTxCount++
				a.stats[chargerExchange]["_"].ActivationFee += r.fee
			}
			return
		}

		setExchangeStatsMap(a.stats, a.date, chargerExchange, token)
		a.stats[chargerExchange]["_"].AddCharge(&a.txScratch)
		a.stats[chargerExchange][token].AddCharge(&a.txScratch)
	}
}

func (a *exchangeStatsAccumulator) buildEnergyProviders() []models.DailyCollectEnergyProvider {
	if a.energyProviders == nil {
		return nil
	}
	items := a.energyProviders.results()
	out := make([]models.DailyCollectEnergyProvider, len(items))
	for i, it := range items {
		out[i] = models.DailyCollectEnergyProvider{
			TxDate:          a.date,
			Exchange:        it.Exchange,
			Provider:        it.Provider,
			TxCount:         it.TxCount,
			DelegatedAmount: it.DelegatedAmount,
		}
	}
	return out
}

func (db *RawDB) DoExchangeStatistics(date string) error {
	return db.DoExchangeStatisticsContext(context.Background(), date)
}

// withDateFlushLock acquires the MySQL advisory lock FlushLockName(namespace, date)
// on a dedicated session connection for the full duration of fn, preventing
// concurrent scan/write races on the same date from flushDailyStats,
// /repair_exchange_statistics, or external maintenance CLIs.
func (db *RawDB) withDateFlushLock(ctx context.Context, date string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	sqlDB, err := db.db.DB()
	if err != nil {
		return err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	var namespace string
	if err := conn.QueryRowContext(ctx, "SELECT CONCAT(@@hostname, ':', @@port, ':', DATABASE())").Scan(&namespace); err != nil {
		return fmt.Errorf("read db namespace: %w", err)
	}
	lockName := FlushLockName(namespace, date)
	var acquired sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", lockName).Scan(&acquired); err != nil {
		return fmt.Errorf("acquire date lock %s: %w", date, err)
	}
	if !acquired.Valid || acquired.Int64 != 1 {
		return fmt.Errorf("daily statistics for %s are already being processed", date)
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var released sql.NullInt64
		if err := conn.QueryRowContext(releaseCtx, "SELECT RELEASE_LOCK(?)", lockName).Scan(&released); err != nil {
			db.logger.Warnf("Release date lock for %s: %v", date, err)
		}
	}()
	return fn()
}

// DoExchangeStatisticsContext recomputes exchange_statistics for a finalized UTC
// day using a single primary-key streaming scan under the per-date advisory lock.
// If the date has already been projected into daily_summary_days, it refreshes
// the charger-dependent summary read models (daily_collect_energy_providers and
// charger_active_count) in the same pass so all charger-backed metrics stay consistent.
func (db *RawDB) DoExchangeStatisticsContext(ctx context.Context, date string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := time.Parse("060102", date); err != nil || len(date) != 6 {
		return fmt.Errorf("invalid exchange statistics date %q", date)
	}
	if db.chargerStore == nil {
		return fmt.Errorf("exchange statistics %s: charger store is not initialized", date)
	}
	if td := db.TrackingDate(); td != "" && date >= td {
		return fmt.Errorf("date %s is not finalized (tracking date %s)", date, td)
	}

	return db.withDateFlushLock(ctx, date, func() error {
		refreshSummary := db.isDailySummaryComplete(ctx, date)

		stats, energyProviders, err := db.scanExchangeStatistics(ctx, date, refreshSummary)
		if err != nil {
			return err
		}

		var (
			chargerActiveCount int64
			hasActiveCount     bool
		)
		if refreshSummary && db.db.WithContext(ctx).Migrator().HasTable(fromStatsPrefix+date) {
			chargerActiveCount, err = db.countActiveChargersForDate(ctx, date)
			if err != nil {
				return fmt.Errorf("count active chargers %s: %w", date, err)
			}
			hasActiveCount = true
		}

		db.exchangeStatsMu.Lock()
		defer db.exchangeStatsMu.Unlock()
		return db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := replaceExchangeStatistics(tx, date, stats); err != nil {
				return err
			}
			if refreshSummary {
				if err := replaceDailyCollectEnergyProviders(tx, date, energyProviders); err != nil {
					return err
				}
				if hasActiveCount {
					if err := tx.Model(&models.DailyAddrActivityStat{}).
						Where("tx_date = ?", date).
						Update("charger_active_count", chargerActiveCount).Error; err != nil {
						return fmt.Errorf("update charger_active_count %s: %w", date, err)
					}
				}
			}
			return nil
		})
	})
}

func (db *RawDB) calculateExchangeStatistics(date string) (map[string]map[string]*models.ExchangeStatistic, error) {
	stats, _, err := db.scanExchangeStatistics(context.Background(), date, false)
	return stats, err
}

func (db *RawDB) scanExchangeStatistics(
	ctx context.Context,
	date string,
	includeEnergyProviders bool,
) (map[string]map[string]*models.ExchangeStatistic, []models.DailyCollectEnergyProvider, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := time.Parse("060102", date); err != nil || len(date) != 6 {
		return nil, nil, fmt.Errorf("invalid exchange statistics date %q", date)
	}
	if db.chargerStore == nil {
		return nil, nil, fmt.Errorf("scan exchange statistics %s: charger store is not initialized", date)
	}

	db.logger.Infof("Start doing exchange statistics for date [%s]", date)
	start := time.Now()

	exchanges := db.snapshotExchangeNames()
	acc := newExchangeStatsAccumulator(date, exchanges, db.validTokens, db.chargerStore.Lookup, includeEnergyProviders)

	table := "transactions_" + date
	var query string
	if includeEnergyProviders {
		query = fmt.Sprintf(`
			SELECT type,
			       COALESCE(name, ''),
			       IF(type = 157, COALESCE(owner_addr, ''), ''),
			       COALESCE(from_addr, ''),
			       COALESCE(to_addr, ''),
			       COALESCE(amount, ''),
			       COALESCE(fee, 0),
			       COALESCE(energy_total, 0),
			       COALESCE(energy_fee, 0),
			       COALESCE(energy_usage, 0),
			       COALESCE(energy_origin_usage, 0),
			       COALESCE(net_usage, 0),
			       COALESCE(net_fee, 0),
			       COALESCE(result, 0)
			FROM `+"`%s`"+` FORCE INDEX (PRIMARY)
			WHERE type <> %d
			  AND ((from_addr <> '' AND to_addr <> '') OR (type = 157 AND result = 1))`,
			table, models.TransferType)
	} else {
		query = fmt.Sprintf(`
			SELECT type,
			       COALESCE(name, ''),
			       '',
			       COALESCE(from_addr, ''),
			       COALESCE(to_addr, ''),
			       COALESCE(amount, ''),
			       COALESCE(fee, 0),
			       COALESCE(energy_total, 0),
			       COALESCE(energy_fee, 0),
			       COALESCE(energy_usage, 0),
			       COALESCE(energy_origin_usage, 0),
			       COALESCE(net_usage, 0),
			       COALESCE(net_fee, 0),
			       0
			FROM `+"`%s`"+` FORCE INDEX (PRIMARY)
			WHERE type <> %d
			  AND from_addr <> '' AND to_addr <> ''`,
			table, models.TransferType)
	}

	const cancelCheckMask = 0xfff
	var scanned int64
	if err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		defer rows.Close()

		var r exchangeStatsRow
		for i := 0; rows.Next(); i++ {
			if i&cancelCheckMask == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if err := rows.Scan(
				&r.txType,
				&r.name,
				&r.ownerAddr,
				&r.fromAddr,
				&r.toAddr,
				&r.amountStr,
				&r.fee,
				&r.energyTotal,
				&r.energyFee,
				&r.energyUsage,
				&r.energyOriginUsage,
				&r.netUsage,
				&r.netFee,
				&r.result,
			); err != nil {
				return err
			}
			acc.add(r)
			scanned++
		}
		return rows.Err()
	}); err != nil {
		return nil, nil, fmt.Errorf("scan transactions %s: %w", date, err)
	}

	db.logger.Infof("Finish exchange statistics for date [%s], scanned [%d] rows in [%s]", date, scanned, time.Since(start))
	return acc.stats, acc.buildEnergyProviders(), nil
}

func (db *RawDB) countActiveChargersForDate(ctx context.Context, date string) (int64, error) {
	fromTable := fromStatsPrefix + date
	query := fmt.Sprintf(
		"SELECT COALESCE(address, '') FROM `%s` FORCE INDEX (PRIMARY) WHERE address <> 'total'",
		fromTable,
	)
	const cancelCheckMask = 0xfff
	exchanges := db.snapshotExchangeNames()
	lookup := newCanonicalChargerLookup(exchanges, db.chargerStore.Lookup)
	var active int64
	err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		defer rows.Close()

		var addr string
		for i := 0; rows.Next(); i++ {
			if i&cancelCheckMask == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if err := rows.Scan(&addr); err != nil {
				return err
			}
			if _, ok := lookup(addr); ok {
				active++
			}
		}
		return rows.Err()
	})
	return active, err
}

func replaceExchangeStatistics(gdb *gorm.DB, date string, exchangeStats map[string]map[string]*models.ExchangeStatistic) error {
	if err := gdb.Delete(&models.ExchangeStatistic{}, "date = ? AND (token IS NULL OR token <> ?)", date, "Special").Error; err != nil {
		return fmt.Errorf("delete exchange stats %s: %w", date, err)
	}
	rows := make([]*models.ExchangeStatistic, 0, len(exchangeStats)*2)
	for _, stats := range exchangeStats {
		for _, stat := range stats {
			rows = append(rows, stat)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	if err := gdb.CreateInBatches(&rows, 500).Error; err != nil {
		return fmt.Errorf("create exchange stats %s: %w", date, err)
	}
	return nil
}

func replaceDailyCollectEnergyProviders(gdb *gorm.DB, date string, providers []models.DailyCollectEnergyProvider) error {
	if err := gdb.Where("tx_date = ?", date).Delete(&models.DailyCollectEnergyProvider{}).Error; err != nil {
		return fmt.Errorf("delete daily_collect_energy_providers %s: %w", date, err)
	}
	if len(providers) == 0 {
		return nil
	}
	if err := gdb.CreateInBatches(&providers, 500).Error; err != nil {
		return fmt.Errorf("create daily_collect_energy_providers %s: %w", date, err)
	}
	return nil
}

func shouldRunRollingExchangeRefresh(trackingDay, flushedDay time.Time) bool {
	return trackingDay.Sub(flushedDay) <= 24*time.Hour
}

func rollingExchangeRefreshDates(anchorDate string, offsets []int) ([]string, error) {
	anchor, err := time.Parse("060102", anchorDate)
	if err != nil || len(anchorDate) != 6 {
		return nil, fmt.Errorf("invalid rolling refresh anchor date %q", anchorDate)
	}
	seen := make(map[string]struct{}, len(offsets))
	dates := make([]string, 0, len(offsets))
	for _, offset := range offsets {
		if offset <= 0 {
			continue
		}
		d := anchor.AddDate(0, 0, -offset).Format("060102")
		if _, dup := seen[d]; dup {
			continue
		}
		seen[d] = struct{}{}
		dates = append(dates, d)
	}
	return dates, nil
}

// RefreshRecentExchangeStatistics recomputes exchange_statistics (and charger-dependent
// daily summaries) across exchangeStatsRollingOffsets prior to anchorDate. Missing
// source tables (e.g. fresh installs, gap days, or archived tables) are skipped.
func (db *RawDB) RefreshRecentExchangeStatistics(ctx context.Context, anchorDate string) error {
	return db.refreshRecentExchangeStatisticsWithOffsets(ctx, anchorDate, exchangeStatsRollingOffsets)
}

func (db *RawDB) refreshRecentExchangeStatisticsWithOffsets(ctx context.Context, anchorDate string, offsets []int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	dates, err := rollingExchangeRefreshDates(anchorDate, offsets)
	if err != nil {
		return err
	}
	var errs []error
	refreshed := 0
	for _, date := range dates {
		if err := ctx.Err(); err != nil {
			return err
		}
		if td := db.TrackingDate(); td != "" && date >= td {
			continue
		}
		if !db.HasTransactionsTable(ctx, date) {
			db.logger.Infof("Skip rolling exchange statistics refresh for [%s]: transactions table absent", date)
			continue
		}
		if refreshed > 0 && rollingExchangeRefreshPace > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(rollingExchangeRefreshPace):
			}
		}
		if err := db.DoExchangeStatisticsContext(ctx, date); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			db.logger.Errorf("Rolling exchange statistics refresh for [%s] failed: %v", date, err)
			errs = append(errs, fmt.Errorf("%s: %w", date, err))
			continue
		}
		refreshed++
	}
	return errors.Join(errs...)
}
