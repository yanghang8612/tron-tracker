//go:build integration

package database

import (
	"context"
	"strings"
	"testing"

	"go.uber.org/zap"

	"tron-tracker/database/models"
)

func TestChargersOnlineCompactionTriggerSwapAndAbort(t *testing.T) {
	db := openChargerTestDB(t, "chargers_compact_e2e_itest")
	if err := db.Exec(
		"CREATE TABLE `chargers` (" +
			"`id` bigint unsigned NOT NULL AUTO_INCREMENT," +
			"`address` varchar(34) DEFAULT NULL," +
			"`exchange_name` longtext," +
			"`backup_address` varchar(34) DEFAULT NULL," +
			"`is_fake` tinyint(1) DEFAULT NULL," +
			"PRIMARY KEY (`id`)," +
			"KEY `idx_chargers_address` (`address`)" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
	).Error; err != nil {
		t.Fatalf("create legacy chargers: %v", err)
	}

	cPlain := addrN(1)
	cWithAddrBk := addrN(2)
	bkAddr := addrN(20)
	cLongEx := addrN(3)
	longEx := strings.Repeat("A", 68) // matches 68-char exchange labels in prod
	cClearedDup := addrN(4)
	cUpdatedLive := addrN(5)
	cInsertedLive := addrN(6)
	cClearsBkLive := addrN(7)
	cClearBkRefresh := addrN(8)
	exAddr := addrN(100)

	// Seed legacy rows including duplicate row that clears backup and NULL address row.
	if err := db.Exec(
		"INSERT INTO `chargers` (address, exchange_name, backup_address, is_fake) VALUES "+
			"(?, 'Binance', '', 0), "+
			"(?, 'OKX', ?, 0), "+
			"(?, ?, 'OKX', 1), "+
			"(?, 'Bybit', ?, 0), "+
			"(?, 'HTX', '', 0), "+
			"(?, 'KuCoin', ?, 0), "+
			"(?, 'Gate', ?, 0), "+
			"(?, 'Bybit', '', 0), "+
			"(NULL, NULL, NULL, NULL)",
		cPlain,
		cWithAddrBk, bkAddr,
		cLongEx, longEx,
		cClearedDup, addrN(40),
		cUpdatedLive,
		cClearsBkLive, addrN(70),
		cClearBkRefresh, addrN(80),
		cClearedDup,
	).Error; err != nil {
		t.Fatal(err)
	}

	// Verify Abort removes triggers and scratch tables cleanly before running full Prepare+Swap.
	ctx := context.Background()
	opts := ChargersCompactOptions{BatchSize: 2}
	if err := PrepareChargersCompaction(ctx, db, opts); err != nil {
		t.Fatalf("prepare before abort: %v", err)
	}
	if err := AbortChargersCompaction(ctx, db, opts); err != nil {
		t.Fatalf("abort: %v", err)
	}
	var trigCnt int64
	_ = db.Raw("SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema=DATABASE() AND trigger_name IN (?,?)",
		chargersInsertTriggerName, chargersUpdateTriggerName).Scan(&trigCnt).Error
	if trigCnt != 0 || db.Migrator().HasTable(chargersStageTable) || db.Migrator().HasTable(chargersDeltaTable) {
		t.Fatalf("abort left artifacts behind (trig=%d)", trigCnt)
	}

	// Re-run Prepare (simulating live DB up through high_water_id)
	if err := PrepareChargersCompaction(ctx, db, opts); err != nil {
		t.Fatalf("prepare: %v", err)
	}

	// Simulate live legacy ChargerStore mutations captured via AFTER INSERT / AFTER UPDATE triggers
	store := NewChargerStore(db, zap.NewNop().Sugar())
	store.Load()
	if !store.legacySchema {
		t.Fatal("expected live store to stay in legacySchema mode during prepare")
	}
	store.ApplyCharge(cInsertedLive, exAddr, true, "Gate")      // live INSERT
	store.ApplyCharge(cUpdatedLive, addrN(50), false, "")       // live UPDATE sets backup
	store.ApplyCharge(cWithAddrBk, addrN(21), false, "")        // live UPDATE sets fake=true
	store.ApplyCharge(cClearsBkLive, addrN(101), true, "Bybit") // direct check for cleared backup via SQL UPDATE below
	store.FlushDirty()

	// Also exercise Refresh clearing an address backup in legacy mode (UPDATE backup_address='')
	cBkKey, _ := decodeAddr(addrN(80))
	if err := store.Refresh(func(n string) string { return n }, func(k [20]byte) (string, bool) {
		if k == cBkKey {
			return "Gate", true
		}
		return "", false
	}); err != nil {
		t.Fatal(err)
	}

	if err := LogChargersCompactionStatus(ctx, db, opts); err != nil {
		t.Fatal(err)
	}

	// Swap atomically
	if err := SwapChargersCompaction(ctx, db, opts); err != nil {
		t.Fatalf("swap: %v", err)
	}

	if hasBackupCol, err := tableHasColumn(ctx, db, "chargers", "backup_address"); err != nil || hasBackupCol {
		t.Fatalf("swapped chargers still has backup_address (has=%v err=%v)", hasBackupCol, err)
	}
	if !db.Migrator().HasTable(chargersOldTable) {
		t.Fatal("expected _compact_old_chargers retained when DropOld=false")
	}
	_ = db.Raw("SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema=DATABASE() AND trigger_name IN (?,?)",
		chargersInsertTriggerName, chargersUpdateTriggerName).Scan(&trigCnt).Error
	if trigCnt != 0 {
		t.Fatalf("triggers not dropped after swap: %d", trigCnt)
	}

	// Fresh ChargerStore must auto-detect compact schema and load identical state
	compacted := NewChargerStore(db, zap.NewNop().Sugar())
	compacted.Load()
	if compacted.legacySchema {
		t.Fatal("expected fresh store to detect compact schema")
	}
	for _, tc := range []struct {
		addr   string
		ex     string
		backup string
		fake   bool
	}{
		{cPlain, "Binance", "", false},
		{cWithAddrBk, "Okex", bkAddr, true},
		{cLongEx, longEx, "OKX", true},
		{cClearedDup, "Bybit", "", false},
		{cUpdatedLive, "HTX", addrN(50), false},
		{cInsertedLive, "Gate", "", false},
		{cClearsBkLive, "KuCoin", "Bybit", true},
		{cClearBkRefresh, "Gate", "", false},
	} {
		view, ok := compacted.Get(tc.addr)
		if !ok || view.ExchangeName != tc.ex || view.BackupAddress != tc.backup || view.IsFake != tc.fake {
			t.Fatalf("parity mismatch for %s: got (%+v, ok=%v), want (ex=%s bk=%s fake=%v)",
				tc.addr, view, ok, tc.ex, tc.backup, tc.fake)
		}
	}

	// Cross-table JOIN with utf8mb4_0900_ai_ci transactions_* must succeed cleanly
	if err := db.Table("transactions_261129").AutoMigrate(&models.Transaction{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Table("transactions_261129").Create(&models.Transaction{
		Height: 1, Type: 1, OwnerAddr: addrN(90), ToAddr: cPlain, Amount: mkTx(1, "A", "A", cPlain, "TRX", 100, 1).Amount,
	}).Error; err != nil {
		t.Fatal(err)
	}
	var joinEx string
	if err := db.Raw("SELECT c.exchange_name FROM transactions_261129 t JOIN chargers c ON c.address = t.to_addr WHERE c.is_fake = 0 LIMIT 1").Scan(&joinEx).Error; err != nil {
		t.Fatalf("cross-table JOIN failed: %v", err)
	}
	if joinEx != "Binance" {
		t.Fatalf("joinEx = %q, want Binance", joinEx)
	}
}
