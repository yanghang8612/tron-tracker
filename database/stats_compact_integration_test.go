//go:build integration

package database

import (
	"context"
	"math/big"
	"testing"
	"time"

	"tron-tracker/database/models"
	"tron-tracker/database/models/types"
)

func createLegacyStatsTablesForTest(t *testing.T, db *RawDB, date string) {
	t.Helper()
	ddlFrom := "CREATE TABLE `from_stats_" + date + "` (" +
		"`id` bigint unsigned NOT NULL AUTO_INCREMENT," +
		"`address` varchar(34) DEFAULT NULL," +
		"`fee` bigint DEFAULT NULL," +
		"`energy_total` bigint DEFAULT NULL," +
		"`energy_fee` bigint DEFAULT NULL," +
		"`energy_usage` bigint DEFAULT NULL," +
		"`energy_origin_usage` bigint DEFAULT NULL," +
		"`net_usage` bigint DEFAULT NULL," +
		"`net_fee` bigint DEFAULT NULL," +
		"`tx_total` bigint DEFAULT NULL," +
		"`trx_total` bigint DEFAULT NULL," +
		"`small_trx_total` bigint DEFAULT NULL," +
		"`trc10_total` bigint DEFAULT NULL," +
		"`trc20_total` bigint DEFAULT NULL," +
		"`sc_total` bigint DEFAULT NULL," +
		"`usdt_total` bigint DEFAULT NULL," +
		"`small_usdt_total` bigint DEFAULT NULL," +
		"`stake_total` bigint DEFAULT NULL," +
		"`delegate_total` bigint DEFAULT NULL," +
		"`vote_total` bigint DEFAULT NULL," +
		"`multi_sig_total` bigint DEFAULT NULL," +
		"`trx_stats` longtext," +
		"`usdt_stats` longtext," +
		"PRIMARY KEY (`id`)," +
		"UNIQUE KEY `idx_from_" + date + "_address` (`address`)," +
		"KEY `idx_fee_addr` (`fee`,`address`)," +
		"KEY `idx_energy_total` (`energy_total`)" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	ddlTo := "CREATE TABLE `to_stats_" + date + "` (" +
		"`id` bigint unsigned NOT NULL AUTO_INCREMENT," +
		"`address` varchar(34) DEFAULT NULL," +
		"`fee` bigint DEFAULT NULL," +
		"`energy_total` bigint DEFAULT NULL," +
		"`energy_fee` bigint DEFAULT NULL," +
		"`energy_usage` bigint DEFAULT NULL," +
		"`energy_origin_usage` bigint DEFAULT NULL," +
		"`net_usage` bigint DEFAULT NULL," +
		"`net_fee` bigint DEFAULT NULL," +
		"`tx_total` bigint DEFAULT NULL," +
		"`trx_total` bigint DEFAULT NULL," +
		"`small_trx_total` bigint DEFAULT NULL," +
		"`trc10_total` bigint DEFAULT NULL," +
		"`trc20_total` bigint DEFAULT NULL," +
		"`sc_total` bigint DEFAULT NULL," +
		"`usdt_total` bigint DEFAULT NULL," +
		"`small_usdt_total` bigint DEFAULT NULL," +
		"`stake_total` bigint DEFAULT NULL," +
		"`delegate_total` bigint DEFAULT NULL," +
		"`vote_total` bigint DEFAULT NULL," +
		"`multi_sig_total` bigint DEFAULT NULL," +
		"`trx_stats` longtext," +
		"`usdt_stats` longtext," +
		"PRIMARY KEY (`id`)," +
		"UNIQUE KEY `idx_to_" + date + "_address` (`address`)" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	ddlUT := "CREATE TABLE `user_token_stats_" + date + "` (" +
		"`id` bigint unsigned NOT NULL AUTO_INCREMENT," +
		"`user` varchar(34) DEFAULT NULL," +
		"`token` varchar(34) DEFAULT NULL," +
		"`from_tx_count` bigint DEFAULT NULL," +
		"`from_amount` longtext," +
		"`from_fee` bigint DEFAULT NULL," +
		"`from_energy_total` bigint DEFAULT NULL," +
		"`from_energy_fee` bigint DEFAULT NULL," +
		"`from_energy_usage` bigint DEFAULT NULL," +
		"`from_energy_origin_usage` bigint DEFAULT NULL," +
		"`from_net_usage` bigint DEFAULT NULL," +
		"`from_net_fee` bigint DEFAULT NULL," +
		"`to_tx_count` bigint DEFAULT NULL," +
		"`to_amount` longtext," +
		"`to_fee` bigint DEFAULT NULL," +
		"`to_energy_total` bigint DEFAULT NULL," +
		"`to_energy_fee` bigint DEFAULT NULL," +
		"`to_energy_usage` bigint DEFAULT NULL," +
		"`to_energy_origin_usage` bigint DEFAULT NULL," +
		"`to_net_usage` bigint DEFAULT NULL," +
		"`to_net_fee` bigint DEFAULT NULL," +
		"PRIMARY KEY (`id`)," +
		"KEY `idx_ut_" + date + "_user` (`user`)," +
		"KEY `idx_ut_" + date + "_token` (`token`)" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	for _, ddl := range []string{ddlFrom, ddlTo, ddlUT} {
		if err := db.db.Exec(ddl).Error; err != nil {
			t.Fatalf("create legacy %s: %v", date, err)
		}
	}
}

func TestRunStatsCompactionAndCompatibility(t *testing.T) {
	db := newFlushTestDB(t)
	now := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)

	// 260801: >60d summarized -> to_stats dropped, totals backfilled
	// 260802: >60d unsummarized -> to_stats kept, from_stats kept uncompacted because requireSummary=true
	// 261015: between 30d and 60d summarized -> compressed from/user_token, slim to_stats
	// 261129: <=30d summarized -> uncompressed from/user_token + idx_fee_addr on from_stats, slim to_stats
	for _, d := range []string{"260801", "260802", "261015", "261129"} {
		createLegacyStatsTablesForTest(t, db, d)
		if err := db.db.Exec(
			"INSERT INTO `from_stats_"+d+"` (address, fee, tx_total, trx_total, trx_stats, usdt_stats) VALUES (?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?)",
			"TAddrA", 100, 2, 1, ",2,1", ",0",
			"total", 500, 10, 4, ",2,3", ",4,2",
		).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.db.Exec(
			"INSERT INTO `to_stats_"+d+"` (address, fee, energy_total, tx_total, trx_total, trx_stats, usdt_stats) VALUES (?, ?, ?, ?, ?, ?, ?)",
			"TAddrB", 50, 200, 3, 2, ",0", ",0",
		).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.db.Exec(
			"INSERT INTO `user_token_stats_"+d+"` (user, token, from_tx_count, from_amount, from_fee, to_tx_count, to_amount) VALUES "+
				"(?, ?, 3, '123456', 90, 1, '789'), (?, ?, 1, '999', 10, 0, '0')",
			"TAddrA", USDT,
			"TAddrA", "TSpamToken111111111111111111111111",
		).Error; err != nil {
			t.Fatal(err)
		}
	}

	for _, d := range []string{"260801", "261015", "261129"} {
		if err := db.db.Create(&models.DailySummaryDay{TxDate: d}).Error; err != nil {
			t.Fatal(err)
		}
	}

	opts := StatsCompactOptions{
		Tables:         map[string]bool{"totals": true, "to": true, "user_token": true, "from": true},
		HotDays:        30,
		ToRetainDays:   60,
		RequireSummary: true,
		ValidTokens:    []string{"TRX", USDT},
		BatchSize:      1, // exercise chunk loop
		Now:            now,
	}
	if err := RunStatsCompaction(context.Background(), db.db, opts); err != nil {
		t.Fatalf("RunStatsCompaction: %v", err)
	}

	// 1. to_stats retention safety: 260801 dropped, 260802 kept (unsummarized), 261015 & 261129 slimmed
	if db.db.Migrator().HasTable("to_stats_260801") {
		t.Fatal("to_stats_260801 should have been dropped")
	}
	if !db.db.Migrator().HasTable("to_stats_260802") {
		t.Fatal("unsummarized to_stats_260802 must be preserved")
	}
	for _, d := range []string{"261015", "261129"} {
		if hasID, err := hasTableColumn(db.db, "to_stats_"+d, "id"); err != nil || hasID {
			t.Fatalf("to_stats_%s still has id column", d)
		}
		if hasExtra, err := hasTableColumn(db.db, "to_stats_"+d, "trx_stats"); err != nil || hasExtra {
			t.Fatalf("to_stats_%s still has legacy trx_stats column", d)
		}
	}

	// 2. from_stats_261015 compressed without idx_fee_addr; from_stats_261129 uncompressed with idx_fee_addr
	for _, d := range []string{"261015", "261129"} {
		if hasID, err := hasTableColumn(db.db, "from_stats_"+d, "id"); err != nil || hasID {
			t.Fatalf("from_stats_%s still has id column", d)
		}
	}
	var hotHasFeeIdx, coldHasFeeIdx int64
	_ = db.db.Raw("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='from_stats_261129' AND index_name='idx_fee_addr'").Scan(&hotHasFeeIdx).Error
	_ = db.db.Raw("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='from_stats_261015' AND index_name='idx_fee_addr'").Scan(&coldHasFeeIdx).Error
	if hotHasFeeIdx == 0 || coldHasFeeIdx != 0 {
		t.Fatalf("idx_fee_addr hot=%d cold=%d, want >0 and 0", hotHasFeeIdx, coldHasFeeIdx)
	}
	// from_stats_260802 stays legacy because requireSummary=true and 260802 not summarized
	if hasID, err := hasTableColumn(db.db, "from_stats_260802", "id"); err != nil || !hasID {
		t.Fatalf("unsummarized from_stats_260802 should not be compacted when RequireSummary=true")
	}

	// Verify cold tables use ROW_FORMAT=Compressed while hot table uses Dynamic
	for _, pair := range []struct {
		table string
		want  string
	}{
		{"from_stats_261015", "Compressed"},
		{"user_token_stats_261015", "Compressed"},
		{"from_stats_261129", "Dynamic"},
	} {
		var rowFormat string
		if err := db.db.Raw("SELECT row_format FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=?", pair.table).Scan(&rowFormat).Error; err != nil {
			t.Fatal(err)
		}
		if rowFormat != pair.want {
			t.Fatalf("%s row_format = %q, want %q", pair.table, rowFormat, pair.want)
		}
	}

	// 3. user_token_stats_261129 filtered to ValidTokens and no id column
	if got := countTable(t, db, "user_token_stats_261129"); got != 1 {
		t.Fatalf("user_token_stats_261129 rows = %d, want 1 (spam token filtered)", got)
	}
	if hasID, err := hasTableColumn(db.db, "user_token_stats_261129", "id"); err != nil || hasID {
		t.Fatalf("user_token_stats_261129 still has id column")
	}

	// 4. daily_total_statistics backfilled and GetTotalStatisticsByDateDays matches legacy total row
	if got := countTable(t, db, "daily_total_statistics"); got != 4 {
		t.Fatalf("daily_total_statistics rows = %d, want 4", got)
	}
	tot := db.GetTotalStatisticsByDateDays(time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC), 2)
	if tot.Fee != 1000 || tot.TxTotal != 20 || tot.TRXStats.Get(1) != 6 || tot.USDTStats.Get(2) != 4 {
		t.Fatalf("GetTotalStatisticsByDateDays mismatch: %+v", tot)
	}

	// 5. aggregateUserStatistic works across legacy + compact from_stats tables, and UserToken readers work on PK (token, user)
	day1 := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	agg := db.GetFromStatisticByDateDays(day1, 1)
	if agg["TAddrA"] == nil || agg["TAddrA"].Fee != 100 || agg["TAddrA"].TRXStats.Get(1) != 1 {
		t.Fatalf("GetFromStatisticByDateDays compact mismatch: %+v", agg["TAddrA"])
	}
	utByToken := db.GetUserTokenStatisticsByDateDaysToken(day1, 1, "USDT", "from_fee > 0")
	if utByToken["TAddrA"] == nil || utByToken["TAddrA"].FromAmount.Cmp(types.NewBigInt(big.NewInt(123456))) != 0 {
		t.Fatalf("GetUserTokenStatisticsByDateDaysToken mismatch: %+v", utByToken["TAddrA"])
	}
	utByUser := db.GetUserTokenStatisticsByDateDaysUserToken(day1, 1, "TAddrA", USDT)
	if utByUser["TAddrA"] == nil || utByUser["TAddrA"].ToTXCount != 1 {
		t.Fatalf("GetUserTokenStatisticsByDateDaysUserToken mismatch: %+v", utByUser["TAddrA"])
	}

	// 6. Cross-table JOIN with utf8mb4 transactions_261129 must succeed without Illegal mix of collations (err 1267)
	seedTxs(t, db, "261129", []*models.Transaction{mkTx(1, "TAddrA", "TAddrA", "TAddrB", "TRX", 1000, 10)})
	var joinCnt int64
	if err := db.db.Raw("SELECT COUNT(*) FROM transactions_261129 t LEFT JOIN to_stats_261129 o ON o.address = t.to_addr WHERE o.address IS NOT NULL").Scan(&joinCnt).Error; err != nil {
		t.Fatalf("cross-table JOIN failed: %v", err)
	}
	if joinCnt != 1 {
		t.Fatalf("joinCnt = %d, want 1", joinCnt)
	}

	// 7. Idempotent second compaction pass must succeed without error
	if err := RunStatsCompaction(context.Background(), db.db, opts); err != nil {
		t.Fatalf("second RunStatsCompaction: %v", err)
	}
}
