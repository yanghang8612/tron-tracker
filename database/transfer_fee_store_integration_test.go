//go:build integration

package database

import (
	"math"
	"testing"
	"time"

	"tron-tracker/database/models"
)

func TestTransferFeeAverageExcludesZeroPerColumn(t *testing.T) {
	rdb := newFlushTestDB(t)
	if err := rdb.db.AutoMigrate(&models.TransferFeeStatistic{}); err != nil {
		t.Fatalf("migrate transfer_fee_statistics: %v", err)
	}

	day := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	rows := []*models.TransferFeeStatistic{
		{
			TrackedAt:         day.Add(1 * time.Hour),
			TronLowPrice:      2.0,
			TronHighPrice:     4.0,
			EthLowPrice:       0.01,
			EthHighPrice:      0.02,
			SolanaLowPrice:    0.01,
			SolanaHighPrice:   0.02,
		},
		{
			// Simulated partial outage: ETH=0 must NOT drag down ETH average,
			// while TRON=4.0 must still count toward TRON average.
			TrackedAt:         day.Add(2 * time.Hour),
			TronLowPrice:      4.0,
			TronHighPrice:     8.0,
			EthLowPrice:       0,
			EthHighPrice:      0,
			SolanaLowPrice:    0.03,
			SolanaHighPrice:   0.06,
		},
		{
			// Outside [2026-12-20, 2026-12-21) window -> must be excluded.
			TrackedAt:         day.Add(24 * time.Hour),
			TronLowPrice:      100.0,
			TronHighPrice:     200.0,
			EthLowPrice:       100.0,
			EthHighPrice:      200.0,
		},
	}
	for _, r := range rows {
		if err := rdb.SaveTransferFeeStatistic(r); err != nil {
			t.Fatalf("save row: %v", err)
		}
	}

	avg, err := rdb.GetTransferFeeAverageByDateDays(day.Add(15*time.Hour), 1)
	if err != nil {
		t.Fatalf("GetTransferFeeAverageByDateDays: %v", err)
	}
	if math.Abs(avg.TronLowPrice-3.0) > 1e-9 || math.Abs(avg.TronHighPrice-6.0) > 1e-9 {
		t.Errorf("TRON avg = (%v, %v), want (3, 6)", avg.TronLowPrice, avg.TronHighPrice)
	}
	if math.Abs(avg.EthLowPrice-0.01) > 1e-9 || math.Abs(avg.EthHighPrice-0.02) > 1e-9 {
		t.Errorf("ETH avg = (%v, %v), want (0.01, 0.02) (zero sample excluded)", avg.EthLowPrice, avg.EthHighPrice)
	}
	if math.Abs(avg.SolanaLowPrice-0.02) > 1e-9 || math.Abs(avg.SolanaHighPrice-0.04) > 1e-9 {
		t.Errorf("Solana avg = (%v, %v), want (0.02, 0.04)", avg.SolanaLowPrice, avg.SolanaHighPrice)
	}
	if avg.BscLowPrice != 0 {
		t.Errorf("BSC avg = %v, want 0 when all samples are 0", avg.BscLowPrice)
	}

	// Empty window must return zeros without scan error.
	emptyAvg, err := rdb.GetTransferFeeAverageByDateDays(day.AddDate(0, 0, -10), 1)
	if err != nil {
		t.Fatalf("empty range returned error: %v", err)
	}
	if emptyAvg.HasData() {
		t.Errorf("expected empty avg to have no data: %+v", emptyAvg)
	}
}
