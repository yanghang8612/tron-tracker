package database

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestCompactTransactionsTableSQL(t *testing.T) {
	ddl := CompactTransactionsTableSQL("transactions_261201")
	for _, want := range []string{
		"CREATE TABLE `transactions_261201`",
		"`id` bigint unsigned NOT NULL AUTO_INCREMENT",
		"`height` int unsigned NOT NULL DEFAULT '0'",
		"`with_memo` tinyint(1) NOT NULL DEFAULT '0'",
		"PRIMARY KEY (`id`)",
		"KEY `idx_transactions_261201_type` (`type`)",
		"CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
	} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("DDL missing %q:\n%s", want, ddl)
		}
	}
	if strings.Contains(ddl, "DEFAULT NULL") {
		t.Fatalf("compact DDL should avoid nullable columns:\n%s", ddl)
	}
}

func TestArchiveParquetPath(t *testing.T) {
	p, err := ArchiveParquetPath("/data/tracker/archive/transactions", "251130")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := filepath.Join("/data/tracker/archive/transactions", "2025", "transactions_251130.parquet")
	if p != want {
		t.Fatalf("got %q, want %q", p, want)
	}
	if _, err := ArchiveParquetPath("/tmp", "bad"); err == nil {
		t.Fatal("expected error for invalid date")
	}
}

func TestVerifyTxParquetFileRoundTripAndCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transactions_251130.parquet")

	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[TxParquetRow](f, parquet.Compression(&parquet.Zstd))
	rows := []TxParquetRow{
		{
			ID: 1, Height: 88000001, Index: 0, Type: 31, Name: "USDT",
			OwnerAddr: "TAAA", FromAddr: "TAAA", ToAddr: "TBBB", Amount: "1000000",
			Fee: 1500000, Result: 1, SigCount: 1, Method: "a9059cbb", WithMemo: 1,
		},
		{
			ID: 2, Height: 88000005, Index: 3, Type: 1, Name: "TRX",
			OwnerAddr: "TCCC", FromAddr: "TCCC", ToAddr: "TDDD", Amount: "<nil>",
			Fee: 250000, Result: 1, SigCount: 2, Method: "", WithMemo: 0,
		},
	}
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	stats, err := VerifyTxParquetFile(path)
	if err != nil {
		t.Fatalf("VerifyTxParquetFile: %v", err)
	}
	want := TxArchiveStats{
		RowCount:  2,
		MinID:     1,
		MaxID:     2,
		MinHeight: 88000001,
		MaxHeight: 88000005,
		FeeSum:    1750000,
	}
	if stats != want {
		t.Fatalf("got %+v, want %+v", stats, want)
	}

	// Corrupt footer and ensure VerifyTxParquetFile rejects it.
	if err := os.WriteFile(path, []byte("not-parquet"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyTxParquetFile(path); err == nil {
		t.Fatal("expected verification error on corrupted file")
	}
}
