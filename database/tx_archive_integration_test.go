//go:build integration

package database

import (
	"context"
	"math/big"
	"os"
	"testing"
	"time"

	"go.uber.org/zap"

	"tron-tracker/database/models"
	"tron-tracker/database/models/types"
)

func TestTxArchiveWorkflowBlockCntAndCompression(t *testing.T) {
	gdb := openChargerTestDB(t, "tx_archive_itest")
	if err := gdb.AutoMigrate(
		&models.Meta{},
		&models.DailySummaryDay{},
		&models.ResourceTransaction{},
		&models.ResourceTransactionDay{},
		&models.TxArchiveDay{},
	); err != nil {
		t.Fatal(err)
	}

	raw := &RawDB{
		db:              gdb,
		trackingDate:    "261201",
		isTableMigrated: make(map[string]bool),
		logger:          zap.NewNop().Sugar(),
	}

	// 1. SaveTransactions should create compact table via createTxTableIfNotExist
	if err := raw.SaveTransactions([]*models.Transaction{
		{
			Height: 90000001, Index: 0, Type: 31, Name: "USDT",
			OwnerAddr: "TAAA", FromAddr: "TAAA", ToAddr: "TBBB",
			Amount: types.NewBigInt(big.NewInt(1000000)), Fee: 500, Result: 1, WithMemo: true,
		},
	}); err != nil {
		t.Fatalf("SaveTransactions: %v", err)
	}
	var nullCols int64
	if err := gdb.Raw(
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='transactions_261201' AND is_nullable='YES'",
	).Scan(&nullCols).Error; err != nil {
		t.Fatal(err)
	}
	if nullCols != 0 {
		t.Fatalf("expected compact non-null columns in transactions_261201, got %d nullable", nullCols)
	}

	// 2. Seed historical finalized table transactions_250101 + cursors + summary day
	for _, kv := range []models.Meta{
		{Key: models.TrackingDateKey, Val: "261201"},
		{Key: models.FlushedDateKey, Val: "261130"},
		{Key: models.CountedDateKey, Val: "261130"},
		{Key: models.CountedWeekKey, Val: "261201"},
	} {
		if err := gdb.Save(&kv).Error; err != nil {
			t.Fatal(err)
		}
	}

	if err := gdb.Exec(CompactTransactionsTableSQL("transactions_250101")).Error; err != nil {
		t.Fatal(err)
	}
	if err := gdb.Table("transactions_250101").Create([]*models.Transaction{
		{Height: 70000010, Index: 0, Type: 57, Name: "TRX", OwnerAddr: "TSTAKE", ToAddr: "TRCV", Amount: types.NewBigInt(big.NewInt(5000000)), Fee: 100, WithMemo: true},
		{Height: 70000025, Index: 1, Type: 54, Name: "TRX", OwnerAddr: "TSTAKE", ToAddr: "", Amount: types.NewBigInt(big.NewInt(9000000)), Fee: 200, WithMemo: false},
		{Height: 70000039, Index: 2, Type: 31, Name: "USDT", OwnerAddr: "TUSR", FromAddr: "TUSR", ToAddr: "TEX", Amount: types.NewBigInt(big.NewInt(12345)), Fee: 300, WithMemo: true},
	}).Error; err != nil {
		t.Fatal(err)
	}

	archiveDir := t.TempDir()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	// Without daily_summary_days, archiver must skip 250101.
	ctx := context.Background()
	if err := RunTxArchive(ctx, gdb, TxArchiveOptions{
		ArchiveDir:           archiveDir,
		HotDays:              60,
		RequireSummary:       true,
		AutoBackfillResource: true,
		Drop:                 true,
		Now:                  now,
	}); err != nil {
		t.Fatalf("RunTxArchive missing summary: %v", err)
	}
	if !gdb.Migrator().HasTable("transactions_250101") {
		t.Fatal("transactions_250101 should not be dropped without daily_summary_days")
	}

	// Mark summary complete and run archive: should auto-backfill resource_transaction_days,
	// write verified Parquet, record tx_archive_days, and drop transactions_250101.
	if err := gdb.Create(&models.DailySummaryDay{TxDate: "250101"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := RunTxArchive(ctx, gdb, TxArchiveOptions{
		ArchiveDir:           archiveDir,
		HotDays:              60,
		RequireSummary:       true,
		AutoBackfillResource: true,
		Drop:                 true,
		Now:                  now,
	}); err != nil {
		t.Fatalf("RunTxArchive: %v", err)
	}
	if gdb.Migrator().HasTable("transactions_250101") {
		t.Fatal("transactions_250101 should be dropped after verified archive")
	}

	var rec models.TxArchiveDay
	if err := gdb.Where("tx_date = ?", "250101").First(&rec).Error; err != nil {
		t.Fatalf("missing tx_archive_days record: %v", err)
	}
	if rec.RowCount != 3 || rec.MinHeight != 70000010 || rec.MaxHeight != 70000039 || rec.FeeSum != 600 {
		t.Fatalf("unexpected archive record: %+v", rec)
	}
	if !raw.isResourceTransactionDayComplete("250101") {
		t.Fatal("expected resource_transaction_days to be auto-backfilled")
	}

	// VerifyOnly must confirm Parquet intact.
	if err := RunTxArchive(ctx, gdb, TxArchiveOptions{
		ArchiveDir: archiveDir,
		VerifyOnly: true,
		Now:        now,
	}); err != nil {
		t.Fatalf("VerifyOnly: %v", err)
	}

	// GetBlockCntByDateDays must resolve from tx_archive_days even though MySQL table is dropped.
	d, _ := time.Parse("060102", "250101")
	if got := raw.GetBlockCntByDateDays(d, 1); got != 30 {
		t.Fatalf("GetBlockCntByDateDays = %d, want 30", got)
	}

	// 3. Hot compression test: table within [14d, 60d) gets compressed cleanly.
	hotDate := time.Now().UTC().AddDate(0, 0, -25).Format("060102")
	hotTbl := "transactions_" + hotDate
	if err := gdb.Exec(CompactTransactionsTableSQL(hotTbl)).Error; err != nil {
		t.Fatal(err)
	}
	nComp, err := reconcileTxCompressionDB(ctx, gdb, zap.NewNop().Sugar(), 14, 60, "261201", 1, 0)
	if err != nil {
		t.Fatalf("reconcileTxCompressionDB: %v", err)
	}
	if nComp != 1 {
		t.Fatalf("compressed count = %d, want 1", nComp)
	}
	var rf string
	_ = gdb.Raw("SELECT row_format FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=?", hotTbl).Scan(&rf).Error
	if rf != "Compressed" {
		t.Fatalf("hot table row_format = %q, want Compressed", rf)
	}

	// Ensure Parquet file actually exists on disk.
	if _, err := os.Stat(rec.ParquetPath); err != nil {
		t.Fatalf("stat parquet: %v", err)
	}
}
