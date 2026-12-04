package database

import (
	"container/heap"
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"time"

	"gorm.io/gorm"

	"tron-tracker/database/models"
)

// DailyTopNLimit caps the number of ranked addresses stored per (date, direction, metric).
// Matches the n*10 (min 1000) per-day candidate pool used by /top_addrs and /top_users.
const DailyTopNLimit = 1000

var (
	fromTopMetrics = []string{
		"fee", "energy_total", "tx_total", "trx_total",
		"small_trx_total", "trc10_total", "usdt_total",
		"delegate_total", "stake_total", "vote_total",
	}
	toTopMetrics = []string{
		"fee", "energy_total", "tx_total", "trx_total",
		"small_trx_total", "trc10_total", "usdt_total",
	}
)

type typeFeeAccum struct {
	txCount int64
	fee     int64
}

type tokenBucketKey struct {
	token    string
	digitLen uint8
}

type tokenBucketAccum struct {
	txCount     int64
	fee         int64
	stakeEnergy int64
	amount      *big.Int
}

type dailyTxSummaryBuilder struct {
	typeFees         [256]typeFeeAccum
	hasTypeFee       [256]bool
	trxTransferCount int64
	trxAmount        *big.Int
	tokenBuckets     map[tokenBucketKey]*tokenBucketAccum
	energyProviders  *collectEnergyProviderAggregator
	scratchAmount    big.Int
}

func newDailyTxSummaryBuilder(chargerLookup func(string) (string, bool)) *dailyTxSummaryBuilder {
	var energyAgg *collectEnergyProviderAggregator
	if chargerLookup != nil {
		energyAgg = newCollectEnergyProviderAggregator(chargerLookup)
	}
	return &dailyTxSummaryBuilder{
		trxAmount:       new(big.Int),
		tokenBuckets:    make(map[tokenBucketKey]*tokenBucketAccum),
		energyProviders: energyAgg,
	}
}

func (b *dailyTxSummaryBuilder) addTx(
	txType uint8,
	name, ownerAddr, fromAddr, toAddr, amountStr string,
	fee, energyUsage, energyOriginUsage int64,
	result uint8,
) {
	if txType != models.TransferType {
		b.hasTypeFee[txType] = true
		b.typeFees[txType].txCount++
		b.typeFees[txType].fee += fee
	}

	if txType == 1 && result == 1 {
		b.trxTransferCount++
		if parseClampedAmount(&b.scratchAmount, amountStr) {
			b.trxAmount.Add(b.trxAmount, &b.scratchAmount)
		}
	}

	if (txType == 31 || txType == 131) && fromAddr != "" && result == 1 && name != "" {
		digitLen := uint8(min(len(amountStr), 255))
		k := tokenBucketKey{token: name, digitLen: digitLen}
		acc := b.tokenBuckets[k]
		if acc == nil {
			acc = &tokenBucketAccum{amount: new(big.Int)}
			b.tokenBuckets[k] = acc
		}
		acc.txCount++
		acc.fee += fee
		acc.stakeEnergy += energyUsage + energyOriginUsage
		if parseClampedAmount(&b.scratchAmount, amountStr) {
			acc.amount.Add(acc.amount, &b.scratchAmount)
		}
	}

	if txType == 157 && result == 1 && b.energyProviders != nil {
		b.energyProviders.add(ownerAddr, toAddr, amountStr)
	}
}

func (b *dailyTxSummaryBuilder) buildTypeFeeStats(date string) []models.DailyTypeFeeStat {
	out := make([]models.DailyTypeFeeStat, 0, 32)
	for t := 0; t < 256; t++ {
		if !b.hasTypeFee[t] {
			continue
		}
		out = append(out, models.DailyTypeFeeStat{
			TxDate:  date,
			TxType:  uint8(t),
			TxCount: b.typeFees[t].txCount,
			Fee:     b.typeFees[t].fee,
		})
	}
	return out
}

func (b *dailyTxSummaryBuilder) buildTokenBuckets(date string) []models.DailyTokenAmountBucket {
	out := make([]models.DailyTokenAmountBucket, 0, len(b.tokenBuckets))
	for k, acc := range b.tokenBuckets {
		out = append(out, models.DailyTokenAmountBucket{
			TxDate:      date,
			Token:       k.token,
			DigitLen:    k.digitLen,
			TxCount:     acc.txCount,
			Fee:         acc.fee,
			StakeEnergy: acc.stakeEnergy,
			Amount:      acc.amount.String(),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Token != out[j].Token {
			return out[i].Token < out[j].Token
		}
		return out[i].DigitLen < out[j].DigitLen
	})
	return out
}

func (b *dailyTxSummaryBuilder) buildEnergyProviders(date string) []models.DailyCollectEnergyProvider {
	if b.energyProviders == nil {
		return nil
	}
	items := b.energyProviders.results()
	out := make([]models.DailyCollectEnergyProvider, len(items))
	for i, it := range items {
		out[i] = models.DailyCollectEnergyProvider{
			TxDate:          date,
			Exchange:        it.Exchange,
			Provider:        it.Provider,
			TxCount:         it.TxCount,
			DelegatedAmount: it.DelegatedAmount,
		}
	}
	return out
}

type topNEntry struct {
	address string
	value   int64
}

// topNMinHeap maintains the best K entries by (value DESC, address ASC).
// Index 0 is the lowest-ranked retained entry so eviction is O(log K).
type topNMinHeap struct {
	limit int
	items []topNEntry
}

func newTopNMinHeap(limit int) *topNMinHeap {
	return &topNMinHeap{limit: limit}
}

func (h *topNMinHeap) Len() int { return len(h.items) }

func (h *topNMinHeap) Less(i, j int) bool {
	if h.items[i].value != h.items[j].value {
		return h.items[i].value < h.items[j].value
	}
	return h.items[i].address > h.items[j].address
}

func (h *topNMinHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *topNMinHeap) Push(x interface{}) {
	h.items = append(h.items, x.(topNEntry))
}

func (h *topNMinHeap) Pop() interface{} {
	old := h.items
	n := len(old)
	item := old[n-1]
	h.items = old[:n-1]
	return item
}

func (h *topNMinHeap) add(address string, value int64) {
	if h.limit <= 0 || value <= 0 {
		return
	}
	if len(h.items) < h.limit {
		heap.Push(h, topNEntry{address: address, value: value})
		return
	}
	worst := h.items[0]
	if value > worst.value || (value == worst.value && address < worst.address) {
		h.items[0] = topNEntry{address: address, value: value}
		heap.Fix(h, 0)
	}
}

func (h *topNMinHeap) sortedRows(date, direction, metric string) []models.DailyAddressTopN {
	if len(h.items) == 0 {
		return nil
	}
	sorted := make([]topNEntry, len(h.items))
	copy(sorted, h.items)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].value != sorted[j].value {
			return sorted[i].value > sorted[j].value
		}
		return sorted[i].address < sorted[j].address
	})
	out := make([]models.DailyAddressTopN, len(sorted))
	for i, it := range sorted {
		out[i] = models.DailyAddressTopN{
			TxDate:    date,
			Direction: direction,
			Metric:    metric,
			RankNum:   uint16(i + 1),
			Address:   it.address,
			Value:     it.value,
		}
	}
	return out
}

type addrStatRow struct {
	address       string
	fee           int64
	energyTotal   int64
	txTotal       int64
	trxTotal      int64
	smallTRXTotal int64
	trc10Total    int64
	usdtTotal     int64
	delegateTotal int64
	stakeTotal    int64
	voteTotal     int64
}

func (r addrStatRow) metric(name string) int64 {
	switch name {
	case "fee":
		return r.fee
	case "energy_total":
		return r.energyTotal
	case "tx_total":
		return r.txTotal
	case "trx_total":
		return r.trxTotal
	case "small_trx_total":
		return r.smallTRXTotal
	case "trc10_total":
		return r.trc10Total
	case "usdt_total":
		return r.usdtTotal
	case "delegate_total":
		return r.delegateTotal
	case "stake_total":
		return r.stakeTotal
	case "vote_total":
		return r.voteTotal
	default:
		return 0
	}
}

type dailyAddrSummaryBuilder struct {
	chargerLookup      func(string) (string, bool)
	fromAddrCount      int64
	chargerActiveCount int64
	txTotals           []int64
	fromTotal          models.DailyNetworkTotal
	toTotal            models.DailyNetworkTotal
	fromHeaps          map[string]*topNMinHeap
	toHeaps            map[string]*topNMinHeap
}

func newDailyAddrSummaryBuilder(date string, topLimit int, chargerLookup func(string) (string, bool)) *dailyAddrSummaryBuilder {
	fromHeaps := make(map[string]*topNMinHeap, len(fromTopMetrics))
	for _, m := range fromTopMetrics {
		fromHeaps[m] = newTopNMinHeap(topLimit)
	}
	toHeaps := make(map[string]*topNMinHeap, len(toTopMetrics))
	for _, m := range toTopMetrics {
		toHeaps[m] = newTopNMinHeap(topLimit)
	}
	return &dailyAddrSummaryBuilder{
		chargerLookup: chargerLookup,
		fromTotal:     models.DailyNetworkTotal{TxDate: date, Direction: "from"},
		toTotal:       models.DailyNetworkTotal{TxDate: date, Direction: "to"},
		fromHeaps:     fromHeaps,
		toHeaps:       toHeaps,
	}
}

func (b *dailyAddrSummaryBuilder) addFrom(r addrStatRow) {
	b.fromAddrCount++
	b.txTotals = append(b.txTotals, r.txTotal)
	if b.chargerLookup != nil {
		if _, ok := b.chargerLookup(r.address); ok {
			b.chargerActiveCount++
		}
	}
	b.fromTotal.Fee += r.fee
	b.fromTotal.EnergyTotal += r.energyTotal
	b.fromTotal.TxTotal += r.txTotal
	b.fromTotal.TRXTotal += r.trxTotal
	b.fromTotal.SmallTRXTotal += r.smallTRXTotal
	b.fromTotal.TRC10Total += r.trc10Total
	b.fromTotal.USDTTotal += r.usdtTotal

	for _, m := range fromTopMetrics {
		b.fromHeaps[m].add(r.address, r.metric(m))
	}
}

func (b *dailyAddrSummaryBuilder) addTo(r addrStatRow) {
	b.toTotal.Fee += r.fee
	b.toTotal.EnergyTotal += r.energyTotal
	b.toTotal.TxTotal += r.txTotal
	b.toTotal.TRXTotal += r.trxTotal
	b.toTotal.SmallTRXTotal += r.smallTRXTotal
	b.toTotal.TRC10Total += r.trc10Total
	b.toTotal.USDTTotal += r.usdtTotal

	for _, m := range toTopMetrics {
		b.toHeaps[m].add(r.address, r.metric(m))
	}
}

func (b *dailyAddrSummaryBuilder) addrTxMedian() int64 {
	if len(b.txTotals) == 0 {
		return 0
	}
	slices.Sort(b.txTotals)
	return b.txTotals[(len(b.txTotals)-1)/2]
}

func (b *dailyAddrSummaryBuilder) buildTopNRows(date string) []models.DailyAddressTopN {
	var out []models.DailyAddressTopN
	for _, m := range fromTopMetrics {
		out = append(out, b.fromHeaps[m].sortedRows(date, "from", m)...)
	}
	for _, m := range toTopMetrics {
		out = append(out, b.toHeaps[m].sortedRows(date, "to", m)...)
	}
	return out
}

func (db *RawDB) isDailySummaryComplete(ctx context.Context, date string) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	var count int64
	err := db.db.WithContext(ctx).Model(&models.DailySummaryDay{}).
		Where("tx_date = ?", date).
		Count(&count).Error
	return err == nil && count > 0
}

func (db *RawDB) completedDailySummaryDays(ctx context.Context, dates []string) map[string]bool {
	completed := make(map[string]bool)
	if len(dates) == 0 {
		return completed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var rows []models.DailySummaryDay
	if err := db.db.WithContext(ctx).Where("tx_date IN ?", dates).Find(&rows).Error; err != nil {
		return completed
	}
	for _, row := range rows {
		completed[row.TxDate] = true
	}
	return completed
}

// BuildDailySummariesForDate performs a single sequential scan of
// transactions_<date>, from_stats_<date>, and to_stats_<date> and atomically
// publishes all 6 compact daily summary tables plus the completion marker.
func (db *RawDB) BuildDailySummariesForDate(ctx context.Context, date string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	txTable := "transactions_" + date
	fromTable := fromStatsPrefix + date
	toTable := toStatsPrefix + date

	if !db.db.Migrator().HasTable(txTable) {
		return fmt.Errorf("build daily summaries %s: missing %s", date, txTable)
	}
	if !db.db.Migrator().HasTable(fromTable) {
		return fmt.Errorf("build daily summaries %s: missing %s", date, fromTable)
	}
	if !db.db.Migrator().HasTable(toTable) {
		return fmt.Errorf("build daily summaries %s: missing %s", date, toTable)
	}

	var chargerLookup func(string) (string, bool)
	if db.chargerStore != nil {
		chargerLookup = newCanonicalChargerLookup(db.snapshotExchangeNames(), db.chargerStore.Lookup)
	}

	txBuilder := newDailyTxSummaryBuilder(chargerLookup)
	const cancelCheckMask = 0xfff

	txQuery := fmt.Sprintf(`
		SELECT type,
		       COALESCE(name, ''),
		       COALESCE(owner_addr, ''),
		       COALESCE(from_addr, ''),
		       COALESCE(to_addr, ''),
		       COALESCE(amount, ''),
		       COALESCE(fee, 0),
		       COALESCE(energy_usage, 0),
		       COALESCE(energy_origin_usage, 0),
		       COALESCE(result, 0)
		FROM %s FORCE INDEX (PRIMARY)`, txTable)
	if err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, txQuery)
		if err != nil {
			return err
		}
		defer rows.Close()

		var (
			txType, result                uint8
			name, owner, from, to, amount string
			fee, energyUse, energyOrigin  int64
		)
		for i := 0; rows.Next(); i++ {
			if i&cancelCheckMask == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if err := rows.Scan(&txType, &name, &owner, &from, &to, &amount, &fee, &energyUse, &energyOrigin, &result); err != nil {
				return err
			}
			txBuilder.addTx(txType, name, owner, from, to, amount, fee, energyUse, energyOrigin, result)
		}
		return rows.Err()
	}); err != nil {
		return fmt.Errorf("scan %s: %w", txTable, err)
	}

	addrBuilder := newDailyAddrSummaryBuilder(date, DailyTopNLimit, chargerLookup)
	fromQuery := fmt.Sprintf(`
		SELECT COALESCE(address, ''),
		       COALESCE(fee, 0),
		       COALESCE(energy_total, 0),
		       COALESCE(tx_total, 0),
		       COALESCE(trx_total, 0),
		       COALESCE(small_trx_total, 0),
		       COALESCE(trc10_total, 0),
		       COALESCE(usdt_total, 0),
		       COALESCE(delegate_total, 0),
		       COALESCE(stake_total, 0),
		       COALESCE(vote_total, 0)
		FROM %s FORCE INDEX (PRIMARY)
		WHERE address <> 'total'`, fromTable)
	if err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, fromQuery)
		if err != nil {
			return err
		}
		defer rows.Close()
		var r addrStatRow
		for i := 0; rows.Next(); i++ {
			if i&cancelCheckMask == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if err := rows.Scan(
				&r.address, &r.fee, &r.energyTotal, &r.txTotal, &r.trxTotal,
				&r.smallTRXTotal, &r.trc10Total, &r.usdtTotal,
				&r.delegateTotal, &r.stakeTotal, &r.voteTotal,
			); err != nil {
				return err
			}
			addrBuilder.addFrom(r)
		}
		return rows.Err()
	}); err != nil {
		return fmt.Errorf("scan %s: %w", fromTable, err)
	}

	toQuery := fmt.Sprintf(`
		SELECT COALESCE(address, ''),
		       COALESCE(fee, 0),
		       COALESCE(energy_total, 0),
		       COALESCE(tx_total, 0),
		       COALESCE(trx_total, 0),
		       COALESCE(small_trx_total, 0),
		       COALESCE(trc10_total, 0),
		       COALESCE(usdt_total, 0)
		FROM %s FORCE INDEX (PRIMARY)
		WHERE address <> 'total'`, toTable)
	if err := withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, toQuery)
		if err != nil {
			return err
		}
		defer rows.Close()
		var r addrStatRow
		for i := 0; rows.Next(); i++ {
			if i&cancelCheckMask == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if err := rows.Scan(
				&r.address, &r.fee, &r.energyTotal, &r.txTotal,
				&r.trxTotal, &r.smallTRXTotal, &r.trc10Total, &r.usdtTotal,
			); err != nil {
				return err
			}
			addrBuilder.addTo(r)
		}
		return rows.Err()
	}); err != nil {
		return fmt.Errorf("scan %s: %w", toTable, err)
	}

	typeFees := txBuilder.buildTypeFeeStats(date)
	tokenBuckets := txBuilder.buildTokenBuckets(date)
	energyProviders := txBuilder.buildEnergyProviders(date)
	addrActivity := models.DailyAddrActivityStat{
		TxDate:             date,
		FromAddrCount:      addrBuilder.fromAddrCount,
		AddrTxMedian:       addrBuilder.addrTxMedian(),
		ChargerActiveCount: addrBuilder.chargerActiveCount,
		TrxTransferCount:   txBuilder.trxTransferCount,
		TrxAmount:          txBuilder.trxAmount.String(),
	}
	totals := []models.DailyNetworkTotal{addrBuilder.fromTotal, addrBuilder.toTotal}
	topNRows := addrBuilder.buildTopNRows(date)

	totalRow := models.NewUserStatistic("")
	hasTotalRow := false
	if err := db.db.WithContext(ctx).Table(fromTable).Where("address = ?", "total").Limit(1).Find(totalRow).Error; err == nil && totalRow.Address == "total" {
		hasTotalRow = true
	}

	db.exchangeStatsMu.Lock()
	defer db.exchangeStatsMu.Unlock()
	return db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, m := range []interface{}{
			&models.DailySummaryDay{},
			&models.DailyCollectEnergyProvider{},
			&models.DailyTokenAmountBucket{},
			&models.DailyTypeFeeStat{},
			&models.DailyAddrActivityStat{},
			&models.DailyNetworkTotal{},
			&models.DailyAddressTopN{},
		} {
			if err := tx.Where("tx_date = ?", date).Delete(m).Error; err != nil {
				return err
			}
		}
		if hasTotalRow {
			if err := tx.Where("tx_date = ?", date).Delete(&models.DailyTotalStatistic{}).Error; err != nil {
				return err
			}
			if err := tx.Create(models.NewDailyTotalStatistic(date, totalRow)).Error; err != nil {
				return err
			}
		}

		if len(energyProviders) > 0 {
			if err := tx.CreateInBatches(&energyProviders, 500).Error; err != nil {
				return err
			}
		}
		if len(tokenBuckets) > 0 {
			if err := tx.CreateInBatches(&tokenBuckets, 500).Error; err != nil {
				return err
			}
		}
		if len(typeFees) > 0 {
			if err := tx.CreateInBatches(&typeFees, 500).Error; err != nil {
				return err
			}
		}
		if err := tx.Create(&addrActivity).Error; err != nil {
			return err
		}
		if err := tx.Create(&totals).Error; err != nil {
			return err
		}
		if len(topNRows) > 0 {
			if err := tx.CreateInBatches(&topNRows, 500).Error; err != nil {
				return err
			}
		}
		return tx.Create(&models.DailySummaryDay{TxDate: date}).Error
	})
}

// BackfillDailySummaries populates daily summary read models over [start, start+days).
// Missing source tables are skipped with a warning so sparse ranges do not abort.
func (db *RawDB) BackfillDailySummaries(ctx context.Context, start time.Time, days int, skipExisting bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	dates := make([]string, 0, days)
	for i := 0; i < days; i++ {
		dates = append(dates, start.AddDate(0, 0, i).Format("060102"))
	}
	var existing map[string]bool
	if skipExisting {
		existing = db.completedDailySummaryDays(ctx, dates)
	}
	for _, date := range dates {
		if err := ctx.Err(); err != nil {
			return err
		}
		if existing[date] {
			db.logger.Infof("Skip daily summary backfill for [%s]: already complete", date)
			continue
		}
		if !db.db.Migrator().HasTable("transactions_"+date) ||
			!db.db.Migrator().HasTable(fromStatsPrefix+date) ||
			!db.db.Migrator().HasTable(toStatsPrefix+date) {
			db.logger.Warnf("Skip daily summary backfill for [%s]: source tables incomplete", date)
			continue
		}
		t0 := time.Now()
		if err := db.BuildDailySummariesForDate(ctx, date); err != nil {
			return err
		}
		db.logger.Infof("Built daily summaries for [%s] in %s", date, time.Since(t0))
	}
	return nil
}
