//go:build integration

package database

import (
	"errors"
	"math/big"
	"testing"

	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"tron-tracker/database/models"
	modeltypes "tron-tracker/database/models/types"
)

func mkAmount(v int64) modeltypes.BigInt {
	return modeltypes.NewBigInt(big.NewInt(v))
}

// newFlushTestDB spins a throwaway MySQL schema and a minimal RawDB wired for
// flush. Skips when no local MySQL (root, empty password) is available.
func newFlushTestDB(t *testing.T) *RawDB {
	const base = "root:@tcp(127.0.0.1:3306)/"
	root, err := gorm.Open(mysql.Open(base+"?charset=utf8mb4&parseTime=True&loc=Local"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Skipf("no local mysql: %v", err)
	}
	if err := root.Exec("CREATE DATABASE IF NOT EXISTS tracker_flush_itest").Error; err != nil {
		t.Skipf("cannot create test db: %v", err)
	}
	t.Cleanup(func() { root.Exec("DROP DATABASE IF EXISTS tracker_flush_itest") })

	gdb, err := gorm.Open(mysql.Open(base+"tracker_flush_itest?charset=utf8mb4&parseTime=True&loc=Local"),
		&gorm.Config{SkipDefaultTransaction: true, Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	if err := gdb.AutoMigrate(
		&models.FeeStatistic{},
		&models.ExchangeStatistic{},
		&models.Charger{},
		&models.ChargerBackup{},
		&models.ResourceTransaction{},
		&models.ResourceTransactionDay{},
		&models.DailySummaryDay{},
		&models.DailyCollectEnergyProvider{},
		&models.DailyTokenAmountBucket{},
		&models.DailyTypeFeeStat{},
		&models.DailyAddrActivityStat{},
		&models.DailyNetworkTotal{},
		&models.DailyAddressTopN{},
		&models.DailyTotalStatistic{},
	); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	rdb := &RawDB{
		db:              gdb,
		exchanges:       map[string]*models.Exchange{},
		validTokens:     map[string]string{"TRX": "TRX", USDT: "USDT"},
		isTableMigrated: map[string]bool{},
		logger:          zap.NewNop().Sugar(),
	}
	rdb.chargerStore = NewChargerStore(gdb, rdb.logger)
	return rdb
}

// seedTxs creates transactions_<date> and inserts rows (some type=255 transfers
// that must be excluded from stats).
func seedTxs(t *testing.T, db *RawDB, date string, txs []*models.Transaction) {
	table := "transactions_" + date
	if err := db.db.Table(table).AutoMigrate(&models.Transaction{}); err != nil {
		t.Fatalf("migrate %s: %v", table, err)
	}
	if err := db.db.Table(table).Create(txs).Error; err != nil {
		t.Fatalf("seed %s: %v", table, err)
	}
}

func countTable(t *testing.T, db *RawDB, table string) int64 {
	var n int64
	if err := db.db.Table(table).Count(&n).Error; err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func TestPersistTrackingMetaAtomic(t *testing.T) {
	db := newFlushTestDB(t)
	if err := db.db.AutoMigrate(&models.Meta{}); err != nil {
		t.Fatalf("migrate meta: %v", err)
	}
	db.db.Create(&models.Meta{Key: models.TrackingDateKey, Val: "250101"})
	db.db.Create(&models.Meta{Key: models.TrackingStartBlockNumKey, Val: "100"})

	if err := db.persistTrackingMeta("250102", 200); err != nil {
		t.Fatalf("persistTrackingMeta: %v", err)
	}

	get := func(k string) string {
		var m models.Meta
		db.db.Where("`key` = ?", k).Take(&m)
		return m.Val
	}
	if get(models.TrackingDateKey) != "250102" || get(models.TrackingStartBlockNumKey) != "200" {
		t.Fatalf("both meta must be updated together: date=%s num=%s",
			get(models.TrackingDateKey), get(models.TrackingStartBlockNumKey))
	}
}

func TestFlushDailyStatsEquivalenceAndIdempotency(t *testing.T) {
	db := newFlushTestDB(t)
	// Use a recent date so DropStaleStatsTables (cutoff = now-1yr) does not
	// drop the freshly-written test tables during the same flush call.
	const date = "260101"

	seedTxs(t, db, date, []*models.Transaction{
		mkTx(1, "A", "A", "B", "TRX", 2_000_000, 100),                  // counted (TRX valid)
		mkTx(1, "A", "A", "C", "TRX", 3_000_000, 200),                  // counted (TRX valid)
		mkTx(31, "D", "D", "E", "TSpamToken111111111111111111111111", 500, 50), // counted in token_stats only, excluded from user_token_stats
		mkTx(255, "X", "A", "B", USDT, 9_000_000, 0),                   // TransferType -> excluded
	})

	if err := db.flushDailyStats(date); err != nil {
		t.Fatalf("flushDailyStats: %v", err)
	}

	// from_stats_<date>: A, D, total (3 rows); excluded transfer doesn't add X
	if got := countTable(t, db, "from_stats_"+date); got != 3 {
		t.Fatalf("from_stats rows = %d, want 3 (A,D,total)", got)
	}
	var a models.UserStatistic
	db.db.Table("from_stats_"+date).Where("address = ?", "A").Take(&a)
	if a.Fee != 300 || a.TxTotal != 2 {
		t.Fatalf("A fee=%d tx=%d, want 300/2 (transfer excluded)", a.Fee, a.TxTotal)
	}

	// Verify compact schema & filtered user_token_stats + daily_total_statistics
	if hasID, err := hasTableColumn(db.db, "from_stats_"+date, "id"); err != nil || hasID {
		t.Fatalf("from_stats_%s should not have id column (hasID=%v, err=%v)", date, hasID, err)
	}
	if hasID, err := hasTableColumn(db.db, "to_stats_"+date, "id"); err != nil || hasID {
		t.Fatalf("to_stats_%s should not have id column (hasID=%v, err=%v)", date, hasID, err)
	}
	if hasID, err := hasTableColumn(db.db, "user_token_stats_"+date, "id"); err != nil || hasID {
		t.Fatalf("user_token_stats_%s should not have id column (hasID=%v, err=%v)", date, hasID, err)
	}
	if got := countTable(t, db, "token_stats_"+date); got != 3 {
		t.Fatalf("token_stats rows = %d, want 3 (TRX, spam token, total)", got)
	}
	if got := countTable(t, db, "user_token_stats_"+date); got != 3 {
		t.Fatalf("user_token_stats rows = %d, want 3 (TRX only for A,B,C; spam excluded)", got)
	}
	if got := countTable(t, db, "daily_total_statistics"); got != 1 {
		t.Fatalf("daily_total_statistics rows = %d, want 1", got)
	}

	// idempotency: second flush must not double rows or values
	if err := db.flushDailyStats(date); err != nil {
		t.Fatalf("second flushDailyStats: %v", err)
	}
	if got := countTable(t, db, "from_stats_"+date); got != 3 {
		t.Fatalf("after re-flush from_stats rows = %d, want 3", got)
	}
	db.db.Table("from_stats_"+date).Where("address = ?", "A").Take(&a)
	if a.Fee != 300 {
		t.Fatalf("after re-flush A fee=%d, want 300 (no doubling)", a.Fee)
	}
	if got := countTable(t, db, "fee_statistics"); got != 1 {
		t.Fatalf("fee_statistics rows = %d, want 1 (delete-before-write)", got)
	}
}

func hasTableColumn(gdb interface{ Raw(string, ...any) *gorm.DB }, table, col string) (bool, error) {
	var cnt int64
	err := gdb.Raw("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?", table, col).Scan(&cnt).Error
	return cnt > 0, err
}

func TestFlushDailyStatsFailedStagingKeepsPublishedTables(t *testing.T) {
	db := newFlushTestDB(t)
	const date = "260102"
	seedTxs(t, db, date, []*models.Transaction{mkTx(1, "A", "A", "B", "TRX", 2_000_000, 100)})
	if err := db.flushDailyStats(date); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Table("transactions_" + date).Create(mkTx(1, "C", "C", "D", "TRX", 3_000_000, 200)).Error; err != nil {
		t.Fatal(err)
	}
	injected := errors.New("simulated staging write failure")
	callback := db.db.Callback().Create()
	const hook = "test:staging"
	if err := callback.Before("gorm:create").Register(hook, func(tx *gorm.DB) {
		if tx.Statement.Table == statsStagePrefix+userTokenStatsPrefix+date {
			tx.AddError(injected)
		}
	}); err != nil {
		t.Fatal(err)
	}
	err := db.flushDailyStats(date)
	callback.Remove(hook)
	if !errors.Is(err, injected) {
		t.Fatalf("expected staging failure, got %v", err)
	}
	if got := countTable(t, db, "from_stats_"+date); got != 2 {
		t.Fatalf("failed flush changed live from_stats rows: %d", got)
	}
	if got := countTable(t, db, "user_token_stats_"+date); got != 2 {
		t.Fatalf("failed flush changed live user_token_stats rows: %d", got)
	}
	if db.db.Migrator().HasTable(statsStagePrefix + fromStatsPrefix + date) {
		t.Fatal("failed flush left a staging table")
	}
	if err := db.flushDailyStats(date); err != nil {
		t.Fatal(err)
	}
	if got := countTable(t, db, "from_stats_"+date); got != 3 {
		t.Fatalf("retry from_stats rows = %d, want 3", got)
	}
	if got := countTable(t, db, "user_token_stats_"+date); got != 4 {
		t.Fatalf("retry user_token_stats rows = %d, want 4", got)
	}
}

func TestSaveTransactionsPropagatesError(t *testing.T) {
	db := newFlushTestDB(t)
	db.trackingDate = "250101"
	// 预置已迁移标记，跳过 createTableIfNotExist 的 AutoMigrate（其在出错时 panic 而非返回
	// error），从而让失败发生在我们关心的 Create 上、被 SaveTransactions 返回。
	db.isTableMigrated["transactions_250101"] = true

	// 关闭底层连接，强制 Create 失败
	under, err := db.db.DB()
	if err != nil {
		t.Fatalf("get sql.DB: %v", err)
	}
	_ = under.Close()

	if err := db.SaveTransactions([]*models.Transaction{{Height: 1, Type: 1, OwnerAddr: "A"}}); err == nil {
		t.Fatal("SaveTransactions must return error when the insert fails")
	}
}

func TestResumeBlockNum(t *testing.T) {
	db := newFlushTestDB(t)

	// 表不存在 -> 回退到 fallback-1
	if n, resumed := resumeBlockNum(db.db, "250101", 5000); resumed || n != 4999 {
		t.Fatalf("missing table: got (%d,%v), want (4999,false)", n, resumed)
	}

	// 有数据 -> MAX(height)
	seedTxs(t, db, "250101", []*models.Transaction{
		mkTx(1, "A", "A", "B", "TRX", 1, 1),
	})
	db.db.Table("transactions_250101").Create([]*models.Transaction{
		{Height: 102, Type: 1, OwnerAddr: "A"},
	})
	if n, resumed := resumeBlockNum(db.db, "250101", 5000); !resumed || n != 102 {
		t.Fatalf("with data: got (%d,%v), want (102,true)", n, resumed)
	}

	// 空表 -> 回退
	if err := db.db.Table("transactions_250102").AutoMigrate(&models.Transaction{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if n, resumed := resumeBlockNum(db.db, "250102", 5000); resumed || n != 4999 {
		t.Fatalf("empty table: got (%d,%v), want (4999,false)", n, resumed)
	}
}

func TestFlushDailyStatsMissingTableNoError(t *testing.T) {
	db := newFlushTestDB(t)
	const date = "260301" // within the last year; no transactions_<date> table created

	// Missing transactions table => nothing to flush => nil (cursor can advance),
	// must NOT error inside DoExchangeStatistics nor leave empty stat tables behind.
	if err := db.flushDailyStats(date); err != nil {
		t.Fatalf("flushDailyStats on a missing transactions table must return nil, got: %v", err)
	}
	if db.db.Migrator().HasTable("from_stats_" + date) {
		t.Fatal("flushDailyStats must not create stat tables when there is no transactions table")
	}
}

func TestRollingExchangeStatsBackfillsDelayedChargerAndCleansFake(t *testing.T) {
	db := newFlushTestDB(t)

	const (
		depositDay = "261128" // Day D: user deposits to new charger before first sweep
		sweepDay   = "261130" // Day D+2: new charger sweeps to hot wallet; fake charger is debunked
	)

	hotWallet := addrN(100)
	delayedCharger := addrN(101)
	fakeCharger := addrN(102)
	userA := addrN(110)
	userB := addrN(111)
	energyProvider := addrN(120)

	db.exchanges[hotWallet] = &models.Exchange{Address: hotWallet, Name: "Binance", OriginName: "Binance Hot"}
	// On depositDay, fakeCharger is mistakenly recognized as a Binance charger,
	// whereas delayedCharger has NOT yet swept to hotWallet so it is unknown.
	db.chargerStore.ApplyCharge(fakeCharger, hotWallet, true, "Binance")
	db.chargerStore.FlushDirty()

	seedTxs(t, db, depositDay, []*models.Transaction{
		// UserA deposits 50 USDT to delayedCharger (will be missed on Day D flush).
		{Type: 31, Name: USDT, OwnerAddr: userA, FromAddr: userA, ToAddr: delayedCharger, Amount: mkAmount(50_000_000), Fee: 13_000_000, EnergyTotal: 65000, Result: 1},
		// Exchange activates delayedCharger with 1 sun TRX (will be misclassified as Withdraw on Day D flush).
		{Type: 1, Name: "TRX", OwnerAddr: hotWallet, FromAddr: hotWallet, ToAddr: delayedCharger, Amount: mkAmount(1), Fee: 1_100_000, Result: 1},
		// Energy provider delegates ENERGY to delayedCharger (will be missed in daily_collect_energy_providers on Day D).
		{Type: 157, Name: "", OwnerAddr: energyProvider, FromAddr: "", ToAddr: delayedCharger, Amount: mkAmount(500_000_000), Result: 1},
		// UserB sends 20 USDT to fakeCharger (falsely counted as Charge on Day D).
		{Type: 31, Name: USDT, OwnerAddr: userB, FromAddr: userB, ToAddr: fakeCharger, Amount: mkAmount(20_000_000), Fee: 6_000_000, EnergyTotal: 32000, Result: 1},
		// delayedCharger has an outbound tx on Day D (to verify charger_active_count refresh on from_stats_D).
		{Type: 1, Name: "TRX", OwnerAddr: delayedCharger, FromAddr: delayedCharger, ToAddr: addrN(130), Amount: mkAmount(100), Fee: 0, Result: 1},
	})

	if err := db.flushDailyStats(depositDay); err != nil {
		t.Fatalf("flushDailyStats(%s): %v", depositDay, err)
	}

	// Preserve a "Special" row written by countForDate across rolling recomputations.
	special := models.NewExchangeStatistic(depositDay, "Binance", "Special")
	special.WithdrawTxCount = 1
	if err := db.db.Create(special).Error; err != nil {
		t.Fatalf("seed Special row: %v", err)
	}

	var before models.ExchangeStatistic
	db.db.Where("date = ? AND name = ? AND token = ?", depositDay, "Binance", "_").Take(&before)
	if before.ChargeTxCount != 1 || before.ChargeFee != 6_000_000 {
		t.Fatalf("before rolling refresh: expect only fakeCharger charge (1, 6M), got count=%d fee=%d", before.ChargeTxCount, before.ChargeFee)
	}
	if before.WithdrawTxCount != 1 || before.ActivationTxCount != 0 {
		t.Fatalf("before rolling refresh: expect activation misclassified as withdraw, got withdraw=%d activation=%d", before.WithdrawTxCount, before.ActivationTxCount)
	}
	var beforeProviders int64
	db.db.Model(&models.DailyCollectEnergyProvider{}).Where("tx_date = ?", depositDay).Count(&beforeProviders)
	if beforeProviders != 0 {
		t.Fatalf("before rolling refresh: expected 0 energy providers, got %d", beforeProviders)
	}
	var beforeActivity models.DailyAddrActivityStat
	db.db.Where("tx_date = ?", depositDay).Take(&beforeActivity)
	if beforeActivity.ChargerActiveCount != 0 {
		t.Fatalf("before rolling refresh: expected charger_active_count=0, got %d", beforeActivity.ChargerActiveCount)
	}

	// Day D+2: delayedCharger finally sweeps to Binance hot wallet, while
	// fakeCharger sends to two unrelated non-exchange addresses and becomes fake.
	db.SaveCharger(delayedCharger, hotWallet, USDT)
	db.SaveCharger(fakeCharger, addrN(140), USDT)
	db.SaveCharger(fakeCharger, addrN(141), USDT)
	db.chargerStore.FlushDirty()

	seedTxs(t, db, sweepDay, []*models.Transaction{
		{Type: 31, Name: USDT, OwnerAddr: delayedCharger, FromAddr: delayedCharger, ToAddr: hotWallet, Amount: mkAmount(50_000_000), Fee: 6_000_000, Result: 1},
	})
	if err := db.flushDailyStats(sweepDay); err != nil {
		t.Fatalf("flushDailyStats(%s): %v", sweepDay, err)
	}

	// Rolling refresh anchored at sweepDay covers depositDay (offset 2) and skips missing dates cleanly.
	if err := db.RefreshRecentExchangeStatistics(t.Context(), sweepDay); err != nil {
		t.Fatalf("RefreshRecentExchangeStatistics(%s): %v", sweepDay, err)
	}

	var after models.ExchangeStatistic
	if err := db.db.Where("date = ? AND name = ? AND token = ?", depositDay, "Binance", "_").Take(&after).Error; err != nil {
		t.Fatalf("query refreshed exchange_statistics: %v", err)
	}
	if after.ChargeTxCount != 1 || after.ChargeFee != 13_000_000 || after.ChargeAmount.String() != "50000000" {
		t.Fatalf("after rolling refresh: expect delayedCharger charge (1, 13M, 50M) and fake removed, got %+v", after)
	}
	if after.WithdrawTxCount != 0 || after.ActivationTxCount != 1 || after.ActivationFee != 1_100_000 {
		t.Fatalf("after rolling refresh: expect activation fixed (withdraw=0, act=1/1.1M), got withdraw=%d act=%d/%d",
			after.WithdrawTxCount, after.ActivationTxCount, after.ActivationFee)
	}

	var afterProviders []models.DailyCollectEnergyProvider
	db.db.Where("tx_date = ?", depositDay).Find(&afterProviders)
	if len(afterProviders) != 1 || afterProviders[0].Exchange != "Binance" || afterProviders[0].Provider != energyProvider || afterProviders[0].DelegatedAmount != "500000000" {
		t.Fatalf("after rolling refresh: daily_collect_energy_providers = %+v", afterProviders)
	}

	var afterActivity models.DailyAddrActivityStat
	db.db.Where("tx_date = ?", depositDay).Take(&afterActivity)
	if afterActivity.ChargerActiveCount != 1 {
		t.Fatalf("after rolling refresh: charger_active_count = %d, want 1", afterActivity.ChargerActiveCount)
	}

	var specialCount int64
	db.db.Model(&models.ExchangeStatistic{}).Where("date = ? AND token = ?", depositDay, "Special").Count(&specialCount)
	if specialCount != 1 {
		t.Fatalf("Special row was wiped by rolling refresh: count=%d", specialCount)
	}
}

func TestDoExchangeStatisticsGuardsAndLock(t *testing.T) {
	db := newFlushTestDB(t)
	const day = "261125"
	db.setTrackingDate("261126")
	seedTxs(t, db, day, []*models.Transaction{
		mkTx(1, "A", "A", "B", "TRX", 2_000_000, 100),
	})

	// 1. Rejects unfinalized date >= trackingDate.
	if err := db.DoExchangeStatisticsContext(t.Context(), "261126"); err == nil {
		t.Fatal("expected error for active trackingDate")
	}

	// 2. Rejects nil chargerStore rather than wiping charger-dependent stats.
	savedStore := db.chargerStore
	db.chargerStore = nil
	if err := db.DoExchangeStatisticsContext(t.Context(), day); err == nil {
		t.Fatal("expected error when chargerStore is nil")
	}
	db.chargerStore = savedStore

	// 3. Respects per-date MySQL advisory lock (FlushLockName) against concurrent workers.
	err := db.withDateFlushLock(t.Context(), day, func() error {
		if lockErr := db.DoExchangeStatisticsContext(t.Context(), day); lockErr == nil {
			t.Fatal("DoExchangeStatisticsContext must fail when per-date advisory lock is held")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// 4. NULL-safe delete removes legacy token IS NULL rows while preserving Special rows.
	if err := db.db.Exec("INSERT INTO exchange_statistics (date, name, token, total_fee) VALUES (?, 'Binance', NULL, 999), (?, 'Binance', 'Special', 777)", day, day).Error; err != nil {
		t.Fatalf("seed null/special rows: %v", err)
	}
	if err := db.DoExchangeStatisticsContext(t.Context(), day); err != nil {
		t.Fatalf("DoExchangeStatisticsContext: %v", err)
	}
	var nullCount, specialCount int64
	db.db.Table("exchange_statistics").Where("date = ? AND token IS NULL", day).Count(&nullCount)
	db.db.Table("exchange_statistics").Where("date = ? AND token = 'Special'", day).Count(&specialCount)
	if nullCount != 0 || specialCount != 1 {
		t.Fatalf("expected null rows cleaned (0) and Special preserved (1), got null=%d special=%d", nullCount, specialCount)
	}
}
