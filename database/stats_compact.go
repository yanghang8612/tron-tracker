package database

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"tron-tracker/database/models"
)

const (
	compactStagePrefix = "_compact_stage_"
	compactOldPrefix   = "_compact_old_"
)

type StatsCompactOptions struct {
	StartDate      string
	Days           int
	Tables         map[string]bool // totals, to, from, user_token
	HotDays        int
	ToRetainDays   int
	RequireSummary bool
	ValidTokens    []string
	BatchSize      uint64
	DryRun         bool
	Order          string // asc or desc
	Sleep          time.Duration
	Now            time.Time
	Logger         *zap.SugaredLogger
}

type tableSizeInfo struct {
	Name   string
	Suffix string
	SizeMB float64
}

func (o *StatsCompactOptions) normalize() error {
	if o.Logger == nil {
		o.Logger = zap.NewNop().Sugar()
	}
	if o.Now.IsZero() {
		o.Now = time.Now().UTC()
	} else {
		o.Now = o.Now.UTC()
	}
	if o.HotDays <= 0 {
		o.HotDays = statsIndexRetainDays
	}
	if o.ToRetainDays <= 0 {
		o.ToRetainDays = toStatsRetentionDays
	}
	if o.BatchSize == 0 {
		o.BatchSize = 100_000
	}
	if o.Order == "" {
		o.Order = "asc"
	}
	if o.Order != "asc" && o.Order != "desc" {
		return fmt.Errorf("invalid order %q (want asc or desc)", o.Order)
	}
	if o.StartDate != "" {
		if len(o.StartDate) != 6 {
			return fmt.Errorf("invalid start date %q (want YYMMDD)", o.StartDate)
		}
		if _, err := time.Parse("060102", o.StartDate); err != nil {
			return fmt.Errorf("invalid start date %q: %w", o.StartDate, err)
		}
		if o.Days <= 0 {
			o.Days = 1
		}
	}
	if len(o.Tables) == 0 {
		o.Tables = map[string]bool{"totals": true, "to": true, "user_token": true, "from": true}
	}
	if o.Tables["user_token"] && len(o.ValidTokens) == 0 {
		return errors.New("valid_tokens must not be empty when compacting user_token_stats")
	}
	return nil
}

func (o *StatsCompactOptions) allowedDateSet() map[string]bool {
	if o.StartDate == "" {
		return nil
	}
	start, err := time.Parse("060102", o.StartDate)
	if err != nil {
		return nil
	}
	set := make(map[string]bool, o.Days)
	for i := 0; i < o.Days; i++ {
		set[start.AddDate(0, 0, i).Format("060102")] = true
	}
	return set
}

// RunStatsCompaction backfills daily_total_statistics, drops expired
// to_stats_* tables once summarized, and safely compacts legacy from_stats_*,
// to_stats_*, and user_token_stats_* tables via chunked copy + atomic RENAME.
func RunStatsCompaction(ctx context.Context, gdb *gorm.DB, opts StatsCompactOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := opts.normalize(); err != nil {
		return err
	}
	if !opts.DryRun {
		if err := gdb.AutoMigrate(&models.DailyTotalStatistic{}); err != nil {
			return fmt.Errorf("automigrate daily_total_statistics: %w", err)
		}
	}

	var namespace string
	if err := gdb.WithContext(ctx).Raw("SELECT CONCAT(@@hostname, ':', @@port, ':', DATABASE())").Scan(&namespace).Error; err != nil {
		return fmt.Errorf("read db namespace: %w", err)
	}

	dateFilter := opts.allowedDateSet()
	hotCutoff := time.Date(opts.Now.Year(), opts.Now.Month(), opts.Now.Day(), 0, 0, 0, 0, time.UTC).
		AddDate(0, 0, -opts.HotDays).Format("060102")
	toCutoff := time.Date(opts.Now.Year(), opts.Now.Month(), opts.Now.Day(), 0, 0, 0, 0, time.UTC).
		AddDate(0, 0, -opts.ToRetainDays).Format("060102")

	if opts.Tables["totals"] {
		if err := compactBackfillDailyTotals(ctx, gdb, dateFilter, opts); err != nil {
			return err
		}
	}
	if opts.Tables["to"] {
		if err := compactToStatsTables(ctx, gdb, namespace, toCutoff, dateFilter, opts); err != nil {
			return err
		}
	}
	if opts.Tables["user_token"] {
		if err := compactUserTokenStatsTables(ctx, gdb, namespace, hotCutoff, dateFilter, opts); err != nil {
			return err
		}
	}
	if opts.Tables["from"] {
		if err := compactFromStatsTables(ctx, gdb, namespace, hotCutoff, dateFilter, opts); err != nil {
			return err
		}
	}
	return nil
}

func listDatedTables(ctx context.Context, gdb *gorm.DB, prefix string, dateFilter map[string]bool, order string) ([]tableSizeInfo, error) {
	like := strings.ReplaceAll(prefix, "_", `\_`) + "%"
	type rawRow struct {
		TableName string  `gorm:"column:table_name"`
		SizeMB    float64 `gorm:"column:mb"`
	}
	var rows []rawRow
	if err := gdb.WithContext(ctx).Raw(
		"SELECT t.table_name, "+
			"COALESCE(ROUND(COALESCE(s.file_size, t.data_length + t.index_length) / 1024 / 1024, 1), 0) AS mb "+
			"FROM information_schema.tables t "+
			"LEFT JOIN information_schema.innodb_tablespaces s ON s.name = CONCAT(t.table_schema, '/', t.table_name) "+
			"WHERE t.table_schema = DATABASE() AND t.table_type = 'BASE TABLE' AND t.table_name LIKE ? "+
			"ORDER BY t.table_name",
		like,
	).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("list %s tables: %w", prefix, err)
	}

	out := make([]tableSizeInfo, 0, len(rows))
	for _, r := range rows {
		if !strings.HasPrefix(r.TableName, prefix) {
			continue
		}
		suffix := strings.TrimPrefix(r.TableName, prefix)
		if len(suffix) != 6 {
			continue
		}
		if _, err := time.Parse("060102", suffix); err != nil {
			continue
		}
		if dateFilter != nil && !dateFilter[suffix] {
			continue
		}
		out = append(out, tableSizeInfo{Name: r.TableName, Suffix: suffix, SizeMB: r.SizeMB})
	}
	sort.Slice(out, func(i, j int) bool {
		if order == "desc" {
			return out[i].Suffix > out[j].Suffix
		}
		return out[i].Suffix < out[j].Suffix
	})
	return out, nil
}

func tableSizeMB(ctx context.Context, gdb *gorm.DB, tableName string) float64 {
	var mb float64
	_ = gdb.WithContext(ctx).Raw(
		"SELECT COALESCE(ROUND(COALESCE(s.file_size, t.data_length + t.index_length) / 1024 / 1024, 1), 0) "+
			"FROM information_schema.tables t "+
			"LEFT JOIN information_schema.innodb_tablespaces s ON s.name = CONCAT(t.table_schema, '/', t.table_name) "+
			"WHERE t.table_schema = DATABASE() AND t.table_name = ?",
		tableName,
	).Scan(&mb).Error
	return mb
}

func tableHasColumn(ctx context.Context, gdb *gorm.DB, tableName, columnName string) (bool, error) {
	var cnt int64
	if err := gdb.WithContext(ctx).Raw(
		"SELECT COUNT(*) FROM information_schema.columns "+
			"WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?",
		tableName, columnName,
	).Scan(&cnt).Error; err != nil {
		return false, err
	}
	return cnt > 0, nil
}

func completedSummaryDateSet(ctx context.Context, gdb *gorm.DB) (map[string]bool, error) {
	var dates []string
	if err := gdb.WithContext(ctx).Table("daily_summary_days").Pluck("tx_date", &dates).Error; err != nil {
		return nil, err
	}
	set := make(map[string]bool, len(dates))
	for _, d := range dates {
		set[d] = true
	}
	return set, nil
}

func withCompactDateLock(ctx context.Context, gdb *gorm.DB, namespace, date string, logger *zap.SugaredLogger, fn func(conn *gorm.DB) error) error {
	return gdb.WithContext(ctx).Connection(func(conn *gorm.DB) error {
		session := conn.Session(&gorm.Session{}).WithContext(ctx)
		lockName := FlushLockName(namespace, date)
		var acquired int
		if err := session.Raw("SELECT GET_LOCK(?, 0)", lockName).Scan(&acquired).Error; err != nil {
			return err
		}
		if acquired != 1 {
			logger.Warnf("Skip %s: advisory lock %s busy", date, lockName)
			return nil
		}
		defer func() {
			var released int
			_ = session.Raw("SELECT RELEASE_LOCK(?)", lockName).Scan(&released).Error
		}()
		return fn(session)
	})
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func compactBackfillDailyTotals(ctx context.Context, gdb *gorm.DB, dateFilter map[string]bool, opts StatsCompactOptions) error {
	tables, err := listDatedTables(ctx, gdb, fromStatsPrefix, dateFilter, opts.Order)
	if err != nil {
		return err
	}

	var existingDates []string
	if gdb.Migrator().HasTable(&models.DailyTotalStatistic{}) {
		if err := gdb.WithContext(ctx).Model(&models.DailyTotalStatistic{}).Pluck("tx_date", &existingDates).Error; err != nil {
			return fmt.Errorf("list daily_total_statistics: %w", err)
		}
	}
	existing := make(map[string]bool, len(existingDates))
	for _, d := range existingDates {
		existing[d] = true
	}

	inserted := 0
	for _, t := range tables {
		if err := ctx.Err(); err != nil {
			return err
		}
		if existing[t.Suffix] {
			continue
		}
		row := models.NewUserStatistic("")
		if err := gdb.WithContext(ctx).Table(t.Name).Where("address = ?", "total").Limit(1).Find(row).Error; err != nil {
			return fmt.Errorf("read %s total: %w", t.Name, err)
		}
		if row.Address != "total" {
			opts.Logger.Warnf("Skip totals backfill %s: missing 'total' row", t.Name)
			continue
		}
		if opts.DryRun {
			opts.Logger.Infof("[dry-run] backfill daily_total_statistics for %s (tx_total=%d, fee=%d)", t.Suffix, row.TxTotal, row.Fee)
			inserted++
			continue
		}
		if err := gdb.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).
			Create(models.NewDailyTotalStatistic(t.Suffix, row)).Error; err != nil {
			return fmt.Errorf("insert daily_total_statistics %s: %w", t.Suffix, err)
		}
		inserted++
	}
	opts.Logger.Infof("Totals backfill complete: inserted %d day(s) into daily_total_statistics", inserted)
	return nil
}

func compactToStatsTables(ctx context.Context, gdb *gorm.DB, namespace, toCutoff string, dateFilter map[string]bool, opts StatsCompactOptions) error {
	tables, err := listDatedTables(ctx, gdb, toStatsPrefix, dateFilter, opts.Order)
	if err != nil {
		return err
	}
	summaryDone, err := completedSummaryDateSet(ctx, gdb)
	if err != nil {
		return fmt.Errorf("read daily_summary_days: %w", err)
	}

	for _, t := range tables {
		if err := ctx.Err(); err != nil {
			return err
		}
		if t.Suffix < toCutoff {
			if !summaryDone[t.Suffix] {
				opts.Logger.Infof("Keep expired %s (%.1f MB): daily_summary_days not ready", t.Name, t.SizeMB)
				continue
			}
			if opts.DryRun {
				opts.Logger.Infof("[dry-run] drop expired %s (%.1f MB, toCutoff=%s)", t.Name, t.SizeMB, toCutoff)
				continue
			}
			if err := withCompactDateLock(ctx, gdb, namespace, t.Suffix, opts.Logger, func(conn *gorm.DB) error {
				if err := conn.Exec("DROP TABLE IF EXISTS `" + t.Name + "`").Error; err != nil {
					return fmt.Errorf("drop %s: %w", t.Name, err)
				}
				opts.Logger.Infof("Dropped expired %s (freed %.1f MB)", t.Name, t.SizeMB)
				return nil
			}); err != nil {
				return err
			}
			if err := sleepWithContext(ctx, opts.Sleep); err != nil {
				return err
			}
			continue
		}

		hasID, err := tableHasColumn(ctx, gdb, t.Name, "id")
		if err != nil {
			return err
		}
		if !hasID {
			continue
		}
		if opts.DryRun {
			opts.Logger.Infof("[dry-run] slim %s (%.1f MB)", t.Name, t.SizeMB)
			continue
		}
		if err := withCompactDateLock(ctx, gdb, namespace, t.Suffix, opts.Logger, func(conn *gorm.DB) error {
			return rebuildTableByID(ctx, conn, t.Name, t.SizeMB, opts,
				func(stage string) string { return CompactToStatsTableSQL(stage) },
				func(stage string, lo, hi uint64) string {
					return fmt.Sprintf(
						"INSERT INTO `%s` (`address`,`fee`,`energy_total`,`tx_total`,`trx_total`,`small_trx_total`,`trc10_total`,`usdt_total`) "+
							"SELECT `address`,COALESCE(`fee`,0),COALESCE(`energy_total`,0),"+
							"GREATEST(COALESCE(`tx_total`,0),0),GREATEST(COALESCE(`trx_total`,0),0),"+
							"GREATEST(COALESCE(`small_trx_total`,0),0),GREATEST(COALESCE(`trc10_total`,0),0),"+
							"GREATEST(COALESCE(`usdt_total`,0),0) "+
							"FROM `%s` WHERE `id` BETWEEN %d AND %d AND `address` IS NOT NULL",
						stage, t.Name, lo, hi,
					)
				},
				func(conn *gorm.DB) (int64, error) {
					var expected int64
					err := conn.Raw("SELECT COUNT(*) FROM `" + t.Name + "` WHERE `address` IS NOT NULL").Scan(&expected).Error
					return expected, err
				},
				func(stage string) error {
					return conn.Exec("ALTER TABLE `" + stage + "` ENGINE=InnoDB").Error
				},
			)
		}); err != nil {
			return err
		}
		if err := sleepWithContext(ctx, opts.Sleep); err != nil {
			return err
		}
	}
	return nil
}

func compactUserTokenStatsTables(ctx context.Context, gdb *gorm.DB, namespace, hotCutoff string, dateFilter map[string]bool, opts StatsCompactOptions) error {
	tables, err := listDatedTables(ctx, gdb, userTokenStatsPrefix, dateFilter, opts.Order)
	if err != nil {
		return err
	}

	tokenPlaceholders := make([]string, len(opts.ValidTokens))
	tokenArgs := make([]any, len(opts.ValidTokens))
	for i, tok := range opts.ValidTokens {
		tokenPlaceholders[i] = "?"
		tokenArgs[i] = tok
	}
	tokenInClause := strings.Join(tokenPlaceholders, ",")

	for _, t := range tables {
		if err := ctx.Err(); err != nil {
			return err
		}
		hasID, err := tableHasColumn(ctx, gdb, t.Name, "id")
		if err != nil {
			return err
		}
		if !hasID {
			continue
		}
		compressed := t.Suffix < hotCutoff
		if opts.DryRun {
			opts.Logger.Infof("[dry-run] compact %s (%.1f MB, compressed=%v)", t.Name, t.SizeMB, compressed)
			continue
		}
		if err := withCompactDateLock(ctx, gdb, namespace, t.Suffix, opts.Logger, func(conn *gorm.DB) error {
			return rebuildUserTokenTable(ctx, conn, t.Name, t.SizeMB, compressed, tokenInClause, tokenArgs, opts)
		}); err != nil {
			return err
		}
		if err := sleepWithContext(ctx, opts.Sleep); err != nil {
			return err
		}
	}
	return nil
}

func rebuildUserTokenTable(
	ctx context.Context,
	conn *gorm.DB,
	table string,
	oldMB float64,
	compressed bool,
	tokenInClause string,
	tokenArgs []any,
	opts StatsCompactOptions,
) error {
	stage := compactStagePrefix + table
	oldBackup := compactOldPrefix + table
	if err := conn.Exec("DROP TABLE IF EXISTS `" + stage + "`, `" + oldBackup + "`").Error; err != nil {
		return err
	}
	if err := conn.Exec(CompactUserTokenStatsTableSQL(stage, false)).Error; err != nil {
		return fmt.Errorf("create %s: %w", stage, err)
	}
	defer func() {
		_ = conn.Exec("DROP TABLE IF EXISTS `" + stage + "`").Error
	}()

	minID, maxID, err := minMaxID(ctx, conn, table)
	if err != nil {
		return err
	}
	var copied int64
	if maxID > 0 {
		for lo := minID; lo <= maxID; {
			if err := ctx.Err(); err != nil {
				return err
			}
			hi := lo + opts.BatchSize - 1
			if hi < lo || hi > maxID {
				hi = maxID
			}
			sql := fmt.Sprintf(
				"INSERT INTO `%s` (`token`,`user`,"+
					"`from_tx_count`,`from_amount`,`from_fee`,`from_energy_total`,`from_energy_fee`,`from_energy_usage`,`from_energy_origin_usage`,`from_net_usage`,`from_net_fee`,"+
					"`to_tx_count`,`to_amount`,`to_fee`,`to_energy_total`,`to_energy_fee`,`to_energy_usage`,`to_energy_origin_usage`,`to_net_usage`,`to_net_fee`) "+
					"SELECT `token`,`user`,"+
					"GREATEST(COALESCE(`from_tx_count`,0),0),"+
					"IF(`from_amount` IS NULL OR `from_amount`='' OR `from_amount`='<nil>','0',`from_amount`),"+
					"COALESCE(`from_fee`,0),COALESCE(`from_energy_total`,0),COALESCE(`from_energy_fee`,0),"+
					"COALESCE(`from_energy_usage`,0),COALESCE(`from_energy_origin_usage`,0),COALESCE(`from_net_usage`,0),COALESCE(`from_net_fee`,0),"+
					"GREATEST(COALESCE(`to_tx_count`,0),0),"+
					"IF(`to_amount` IS NULL OR `to_amount`='' OR `to_amount`='<nil>','0',`to_amount`),"+
					"COALESCE(`to_fee`,0),COALESCE(`to_energy_total`,0),COALESCE(`to_energy_fee`,0),"+
					"COALESCE(`to_energy_usage`,0),COALESCE(`to_energy_origin_usage`,0),COALESCE(`to_net_usage`,0),COALESCE(`to_net_fee`,0) "+
					"FROM `%s` WHERE `id` BETWEEN %d AND %d AND `token` IN (%s) AND `user` IS NOT NULL AND `user` <> ''",
				stage, table, lo, hi, tokenInClause,
			)
			res := conn.Exec(sql, tokenArgs...)
			if res.Error != nil {
				return fmt.Errorf("copy %s [%d..%d]: %w", table, lo, hi, res.Error)
			}
			copied += res.RowsAffected
			if hi == maxID {
				break
			}
			lo = hi + 1
		}
	}

	alterSQL := "ALTER TABLE `" + stage + "` ENGINE=InnoDB"
	if compressed {
		alterSQL = "ALTER TABLE `" + stage + "` ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8"
	}
	if err := conn.Exec(alterSQL).Error; err != nil {
		return fmt.Errorf("pack %s: %w", stage, err)
	}

	var stageCount, expectedCount int64
	if err := conn.Raw("SELECT COUNT(*) FROM `" + stage + "`").Scan(&stageCount).Error; err != nil {
		return err
	}
	if stageCount != copied {
		return fmt.Errorf("verify %s: stage count %d != copied %d", table, stageCount, copied)
	}
	if err := conn.Raw(
		"SELECT COUNT(*) FROM `"+table+"` WHERE `token` IN ("+tokenInClause+") AND `user` IS NOT NULL AND `user` <> ''",
		tokenArgs...,
	).Scan(&expectedCount).Error; err != nil {
		return err
	}
	if stageCount != expectedCount {
		return fmt.Errorf("verify %s: stage count %d != expected %d", table, stageCount, expectedCount)
	}

	if err := atomicSwapAndDropOld(conn, table, stage, oldBackup); err != nil {
		return err
	}
	newMB := tableSizeMB(ctx, conn, table)
	opts.Logger.Infof("Compacted %s (compressed=%v): rows=%d size %.1f MB -> %.1f MB",
		table, compressed, stageCount, oldMB, newMB)
	return nil
}

func compactFromStatsTables(ctx context.Context, gdb *gorm.DB, namespace, hotCutoff string, dateFilter map[string]bool, opts StatsCompactOptions) error {
	tables, err := listDatedTables(ctx, gdb, fromStatsPrefix, dateFilter, opts.Order)
	if err != nil {
		return err
	}
	var summaryDone map[string]bool
	if opts.RequireSummary {
		summaryDone, err = completedSummaryDateSet(ctx, gdb)
		if err != nil {
			return fmt.Errorf("read daily_summary_days: %w", err)
		}
	}

	for _, t := range tables {
		if err := ctx.Err(); err != nil {
			return err
		}
		if opts.RequireSummary && !summaryDone[t.Suffix] {
			opts.Logger.Infof("Skip %s: waiting for daily_summary_days", t.Name)
			continue
		}
		hasID, err := tableHasColumn(ctx, gdb, t.Name, "id")
		if err != nil {
			return err
		}
		if !hasID {
			continue
		}
		compressed := t.Suffix < hotCutoff
		if opts.DryRun {
			opts.Logger.Infof("[dry-run] compact %s (%.1f MB, compressed=%v)", t.Name, t.SizeMB, compressed)
			continue
		}
		if err := withCompactDateLock(ctx, gdb, namespace, t.Suffix, opts.Logger, func(conn *gorm.DB) error {
			return rebuildTableByID(ctx, conn, t.Name, t.SizeMB, opts,
				func(stage string) string { return CompactFromStatsTableSQL(stage, false) },
				func(stage string, lo, hi uint64) string {
					return fmt.Sprintf(
						"INSERT INTO `%s` (`address`,`fee`,`energy_total`,`energy_fee`,`energy_usage`,`energy_origin_usage`,"+
							"`net_usage`,`net_fee`,`tx_total`,`trx_total`,`small_trx_total`,`trc10_total`,`trc20_total`,"+
							"`sc_total`,`usdt_total`,`small_usdt_total`,`stake_total`,`delegate_total`,`vote_total`,`multi_sig_total`,"+
							"`trx_stats`,`usdt_stats`) "+
							"SELECT `address`,COALESCE(`fee`,0),COALESCE(`energy_total`,0),COALESCE(`energy_fee`,0),"+
							"COALESCE(`energy_usage`,0),COALESCE(`energy_origin_usage`,0),COALESCE(`net_usage`,0),COALESCE(`net_fee`,0),"+
							"GREATEST(COALESCE(`tx_total`,0),0),GREATEST(COALESCE(`trx_total`,0),0),GREATEST(COALESCE(`small_trx_total`,0),0),"+
							"GREATEST(COALESCE(`trc10_total`,0),0),GREATEST(COALESCE(`trc20_total`,0),0),GREATEST(COALESCE(`sc_total`,0),0),"+
							"GREATEST(COALESCE(`usdt_total`,0),0),GREATEST(COALESCE(`small_usdt_total`,0),0),GREATEST(COALESCE(`stake_total`,0),0),"+
							"GREATEST(COALESCE(`delegate_total`,0),0),GREATEST(COALESCE(`vote_total`,0),0),GREATEST(COALESCE(`multi_sig_total`,0),0),"+
							"IF(`trx_stats` IS NULL OR `trx_stats`='' OR `trx_stats`='<nil>',',0',`trx_stats`),"+
							"IF(`usdt_stats` IS NULL OR `usdt_stats`='' OR `usdt_stats`='<nil>',',0',`usdt_stats`) "+
							"FROM `%s` WHERE `id` BETWEEN %d AND %d AND `address` IS NOT NULL",
						stage, t.Name, lo, hi,
					)
				},
				func(conn *gorm.DB) (int64, error) {
					var expected int64
					err := conn.Raw("SELECT COUNT(*) FROM `" + t.Name + "` WHERE `address` IS NOT NULL").Scan(&expected).Error
					return expected, err
				},
				func(stage string) error {
					if compressed {
						return conn.Exec("ALTER TABLE `" + stage + "` ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8").Error
					}
					return conn.Exec("ALTER TABLE `" + stage + "` ENGINE=InnoDB, ADD INDEX idx_fee_addr (fee)").Error
				},
			)
		}); err != nil {
			return err
		}
		if err := sleepWithContext(ctx, opts.Sleep); err != nil {
			return err
		}
	}
	return nil
}

func minMaxID(ctx context.Context, conn *gorm.DB, table string) (uint64, uint64, error) {
	type bounds struct {
		MinID uint64 `gorm:"column:min_id"`
		MaxID uint64 `gorm:"column:max_id"`
	}
	var b bounds
	if err := conn.WithContext(ctx).Raw("SELECT COALESCE(MIN(id), 0) AS min_id, COALESCE(MAX(id), 0) AS max_id FROM `" + table + "`").Scan(&b).Error; err != nil {
		return 0, 0, err
	}
	return b.MinID, b.MaxID, nil
}

func rebuildTableByID(
	ctx context.Context,
	conn *gorm.DB,
	table string,
	oldMB float64,
	opts StatsCompactOptions,
	ddlFn func(stage string) string,
	insertSQLFn func(stage string, lo, hi uint64) string,
	expectedCountFn func(conn *gorm.DB) (int64, error),
	postCopyFn func(stage string) error,
) error {
	stage := compactStagePrefix + table
	oldBackup := compactOldPrefix + table
	if err := conn.Exec("DROP TABLE IF EXISTS `" + stage + "`, `" + oldBackup + "`").Error; err != nil {
		return err
	}
	if err := conn.Exec(ddlFn(stage)).Error; err != nil {
		return fmt.Errorf("create %s: %w", stage, err)
	}
	defer func() {
		_ = conn.Exec("DROP TABLE IF EXISTS `" + stage + "`").Error
	}()

	minID, maxID, err := minMaxID(ctx, conn, table)
	if err != nil {
		return err
	}
	if maxID > 0 {
		for lo := minID; lo <= maxID; {
			if err := ctx.Err(); err != nil {
				return err
			}
			hi := lo + opts.BatchSize - 1
			if hi < lo || hi > maxID {
				hi = maxID
			}
			if err := conn.Exec(insertSQLFn(stage, lo, hi)).Error; err != nil {
				return fmt.Errorf("copy %s [%d..%d]: %w", table, lo, hi, err)
			}
			if hi == maxID {
				break
			}
			lo = hi + 1
		}
	}

	if postCopyFn != nil {
		if err := postCopyFn(stage); err != nil {
			return fmt.Errorf("post-copy %s: %w", stage, err)
		}
	}

	var stageCount int64
	if err := conn.Raw("SELECT COUNT(*) FROM `" + stage + "`").Scan(&stageCount).Error; err != nil {
		return err
	}
	expected, err := expectedCountFn(conn)
	if err != nil {
		return err
	}
	if stageCount != expected {
		return fmt.Errorf("verify %s: stage count %d != expected %d", table, stageCount, expected)
	}

	if err := atomicSwapAndDropOld(conn, table, stage, oldBackup); err != nil {
		return err
	}
	newMB := tableSizeMB(ctx, conn, table)
	opts.Logger.Infof("Compacted %s: rows=%d size %.1f MB -> %.1f MB", table, stageCount, oldMB, newMB)
	return nil
}

func atomicSwapAndDropOld(conn *gorm.DB, liveTable, stageTable, oldTable string) error {
	if err := conn.Exec("RENAME TABLE `" + liveTable + "` TO `" + oldTable + "`, `" + stageTable + "` TO `" + liveTable + "`").Error; err != nil {
		return fmt.Errorf("rename %s: %w", liveTable, err)
	}
	if err := conn.Exec("DROP TABLE IF EXISTS `" + oldTable + "`").Error; err != nil {
		return fmt.Errorf("drop old %s: %w", oldTable, err)
	}
	return nil
}
