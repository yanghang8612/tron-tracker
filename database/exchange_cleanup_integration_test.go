//go:build integration

package database

import (
	"context"
	"testing"

	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"tron-tracker/database/models"
)

func TestRunExchangeCleanupEndToEnd(t *testing.T) {
	const base = "root:@tcp(127.0.0.1:3306)/"
	root, err := gorm.Open(mysql.Open(base+"?charset=utf8mb4&parseTime=True&loc=Local"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Skipf("no local mysql: %v", err)
	}
	if err := root.Exec("DROP DATABASE IF EXISTS tracker_cleanup_itest").Error; err != nil {
		t.Skipf("cannot drop test db: %v", err)
	}
	if err := root.Exec("CREATE DATABASE tracker_cleanup_itest").Error; err != nil {
		t.Skipf("cannot create test db: %v", err)
	}
	t.Cleanup(func() { root.Exec("DROP DATABASE IF EXISTS tracker_cleanup_itest") })

	gdb, err := gorm.Open(mysql.Open(base+"tracker_cleanup_itest?charset=utf8mb4&parseTime=True&loc=Local"),
		&gorm.Config{SkipDefaultTransaction: true, Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	if err := gdb.AutoMigrate(&models.Exchange{}); err != nil {
		t.Fatalf("migrate exchanges: %v", err)
	}
	if err := gdb.Exec(CompactChargersTableSQL("chargers")).Error; err != nil {
		t.Fatalf("create compact chargers: %v", err)
	}
	if err := gdb.Exec(CompactChargerBackupsTableSQL("charger_backups")).Error; err != nil {
		t.Fatalf("create compact charger_backups: %v", err)
	}

	// Seed exchanges: empty rows, split UPay/AnWin/001k/West/Binance/Binance US/MEXC/Kraken/Cobo Custody/Bitpie/TronLucky
	emptyHot := cleanupTestAddr(101)
	seedExchanges := []models.Exchange{
		{Address: emptyHot, Name: "", OriginName: ""},
		{Address: cleanupTestAddr(102), Name: "MEXC", OriginName: "MEXC"},
		{Address: cleanupTestAddr(103), Name: "Cobo Custody", OriginName: "Cobo Custody"},
		{Address: cleanupTestAddr(104), Name: "Kraken", OriginName: "Kraken: Hot Wallet"},
		{Address: cleanupTestAddr(105), Name: "KuCoin", OriginName: "KuCoin 1"},
		{Address: cleanupTestAddr(106), Name: "UPay Business", OriginName: "UPay Business 13"},
		{Address: cleanupTestAddr(107), Name: "UPay SG", OriginName: "UPay SG 22"},
		{Address: cleanupTestAddr(108), Name: "AnWin Withdrawal", OriginName: "AnWin Withdrawal 1"},
		{Address: cleanupTestAddr(109), Name: "001K Bot", OriginName: "001K Bot"},
		{Address: cleanupTestAddr(110), Name: "001k.bot", OriginName: "001k.bot Hot Wallet 1"},
		{Address: cleanupTestAddr(111), Name: "West", OriginName: "West Wallet"},
		{Address: cleanupTestAddr(112), Name: "Binance", OriginName: "Binance-Hot 1"},
		{Address: cleanupTestAddr(113), Name: "Binance US", OriginName: "Binance US"},
		{Address: cleanupTestAddr(114), Name: "Bitpie", OriginName: "Bitpie Hot Wallet"},
		{Address: cleanupTestAddr(115), Name: "TronLucky", OriginName: "TronLucky Defi"},
	}
	if err := gdb.Create(&seedExchanges).Error; err != nil {
		t.Fatalf("seed exchanges: %v", err)
	}

	// Seed chargers + charger_backups covering every false-positive and true-positive case.
	chMEXC := cleanupTestAddr(201)
	chCobo := cleanupTestAddr(202)
	chKraken := cleanupTestAddr(203)
	chKuCoin := cleanupTestAddr(204)
	chAnWin := cleanupTestAddr(205)
	chWest := cleanupTestAddr(206)
	chRealCross := cleanupTestAddr(207) // Bitpie <-> TronLucky: MUST stay fake
	chBinanceUS := cleanupTestAddr(208) // Binance <-> Binance US: MUST stay fake
	chAddrBk := cleanupTestAddr(209)    // Real address backup: MUST stay fake
	chExAddr := cleanupTestAddr(102)    // Exchange address itself: MUST NOT unfake

	seedChargers := []models.Charger{
		{Address: chMEXC, ExchangeName: "MXC", IsFake: true},
		{Address: chCobo, ExchangeName: "", IsFake: true},
		{Address: chKraken, ExchangeName: "Kraken", IsFake: true},
		{Address: chKuCoin, ExchangeName: "Kucoin", IsFake: true},
		{Address: chAnWin, ExchangeName: "AnWin Withdrawal", IsFake: true},
		{Address: chWest, ExchangeName: "West", IsFake: true},
		{Address: chRealCross, ExchangeName: "Bitpie", IsFake: true},
		{Address: chBinanceUS, ExchangeName: "Binance", IsFake: true},
		{Address: chAddrBk, ExchangeName: "Binance", IsFake: true},
		{Address: chExAddr, ExchangeName: "MXC", IsFake: true},
	}
	if err := gdb.Create(&seedChargers).Error; err != nil {
		t.Fatalf("seed chargers: %v", err)
	}
	seedBackups := []models.ChargerBackup{
		{Address: chMEXC, BackupAddress: "MEXC"},
		{Address: chCobo, BackupAddress: "Cobo Custody"},
		{Address: chKraken, BackupAddress: "Kraken:"},
		{Address: chKuCoin, BackupAddress: "KuCoin"},
		{Address: chAnWin, BackupAddress: "AnWin"},
		{Address: chWest, BackupAddress: "WestWallet"},
		{Address: chRealCross, BackupAddress: "TronLucky"},
		{Address: chBinanceUS, BackupAddress: "Binance US"},
		{Address: chAddrBk, BackupAddress: cleanupTestAddr(250)},
		{Address: chExAddr, BackupAddress: "MEXC"},
	}
	if err := gdb.Create(&seedBackups).Error; err != nil {
		t.Fatalf("seed backups: %v", err)
	}

	// 1. Dry-run must report exact counts without mutating DB.
	dryReport, err := RunExchangeCleanup(context.Background(), gdb, ExchangeCleanupOptions{
		DryRun:    true,
		BatchSize: 3, // force multiple keyset batches
		Logger:    zap.NewNop().Sugar(),
	})
	if err != nil {
		t.Fatalf("dry-run failed: %v", err)
	}
	if len(dryReport.EmptyExchanges) != 1 || dryReport.UnfakedTotal != 6 ||
		dryReport.SkippedRealConflict != 2 || dryReport.SkippedAddrBackups != 1 || dryReport.SkippedExchangeAddr != 1 {
		t.Fatalf("unexpected dry-run report: %+v", dryReport)
	}
	var countBefore int64
	gdb.Model(&models.Exchange{}).Count(&countBefore)
	if countBefore != int64(len(seedExchanges)) {
		t.Fatalf("dry-run mutated exchanges: count=%d", countBefore)
	}

	// 2. Apply mode performs cleanup atomically.
	applyReport, err := RunExchangeCleanup(context.Background(), gdb, ExchangeCleanupOptions{
		DryRun:    false,
		BatchSize: 3,
		Logger:    zap.NewNop().Sugar(),
	})
	if err != nil {
		t.Fatalf("apply failed: %v", err)
	}
	if applyReport.UnfakedTotal != 6 || len(applyReport.EmptyExchanges) != 1 {
		t.Fatalf("unexpected apply report: %+v", applyReport)
	}

	// Verify exchanges table state: empty deleted, UPay/AnWin/001k.bot/WestWallet renamed, Binance US distinct.
	var remainingEx []models.Exchange
	gdb.Find(&remainingEx)
	if len(remainingEx) != len(seedExchanges)-1 {
		t.Fatalf("exchanges count=%d, want %d", len(remainingEx), len(seedExchanges)-1)
	}
	exByAddr := make(map[string]string, len(remainingEx))
	for _, ex := range remainingEx {
		exByAddr[ex.Address] = ex.Name
	}
	for addr, want := range map[string]string{
		cleanupTestAddr(106): "UPay",
		cleanupTestAddr(107): "UPay",
		cleanupTestAddr(108): "AnWin",
		cleanupTestAddr(109): "001k.bot",
		cleanupTestAddr(111): "WestWallet",
		cleanupTestAddr(112): "Binance",
		cleanupTestAddr(113): "Binance US",
	} {
		if exByAddr[addr] != want {
			t.Fatalf("exchange[%s] = %q, want %q", addr, exByAddr[addr], want)
		}
	}

	// Verify unfaked chargers are now is_fake=0 with canonical exchange_name and backup removed.
	for addr, wantEx := range map[string]string{
		chMEXC:   "MEXC",
		chCobo:   "Cobo Custody",
		chKraken: "Kraken",
		chKuCoin: "KuCoin",
		chAnWin:  "AnWin",
		chWest:   "WestWallet",
	} {
		var ch models.Charger
		if err := gdb.Where("address = ?", addr).First(&ch).Error; err != nil {
			t.Fatalf("load charger %s: %v", addr, err)
		}
		if ch.IsFake || ch.ExchangeName != wantEx {
			t.Fatalf("charger %s = (%q, fake=%t), want (%q, fake=false)", addr, ch.ExchangeName, ch.IsFake, wantEx)
		}
		var bkCnt int64
		gdb.Model(&models.ChargerBackup{}).Where("address = ?", addr).Count(&bkCnt)
		if bkCnt != 0 {
			t.Fatalf("charger_backups not cleared for %s", addr)
		}
	}

	// Verify genuine conflicts, addr backups, and exchange-owned addresses remained fake with backup intact.
	for _, addr := range []string{chRealCross, chBinanceUS, chAddrBk, chExAddr} {
		var ch models.Charger
		gdb.Where("address = ?", addr).First(&ch)
		if !ch.IsFake {
			t.Fatalf("charger %s should have stayed fake", addr)
		}
		var bkCnt int64
		gdb.Model(&models.ChargerBackup{}).Where("address = ?", addr).Count(&bkCnt)
		if bkCnt != 1 {
			t.Fatalf("charger_backups unexpectedly deleted for %s", addr)
		}
	}

	// 3. Re-running apply is a 100% no-op (idempotent).
	secondReport, err := RunExchangeCleanup(context.Background(), gdb, ExchangeCleanupOptions{
		DryRun:    false,
		BatchSize: 3,
		Logger:    zap.NewNop().Sugar(),
	})
	if err != nil {
		t.Fatalf("second apply failed: %v", err)
	}
	if len(secondReport.EmptyExchanges) != 0 || len(secondReport.RenamedExchanges) != 0 || secondReport.UnfakedTotal != 0 {
		t.Fatalf("cleanup is not idempotent: %+v", secondReport)
	}
}
