package database

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"go.uber.org/zap"
	"gorm.io/gorm"

	"tron-tracker/database/models"
)

const (
	txPrefix            = "transactions_"
	txArchiveDefaultDir = "/data/tracker/archive/transactions"
	txParquetRowGroup   = 131_072
)

// TxParquetRow mirrors all 20 columns of transactions_YYMMDD for Parquet archival.
// WithMemo is stored as uint8 (0/1) so MySQL-style numeric filters work cleanly in DuckDB.
type TxParquetRow struct {
	ID                uint64 `parquet:"id" gorm:"column:id"`
	Height            uint64 `parquet:"height" gorm:"column:height"`
	Index             uint16 `parquet:"index" gorm:"column:index"`
	Type              uint8  `parquet:"type" gorm:"column:type"`
	Name              string `parquet:"name,dict" gorm:"column:name"`
	OwnerAddr         string `parquet:"owner_addr,dict" gorm:"column:owner_addr"`
	FromAddr          string `parquet:"from_addr,dict" gorm:"column:from_addr"`
	ToAddr            string `parquet:"to_addr,dict" gorm:"column:to_addr"`
	Amount            string `parquet:"amount" gorm:"column:amount"`
	Fee               int64  `parquet:"fee" gorm:"column:fee"`
	EnergyTotal       int64  `parquet:"energy_total" gorm:"column:energy_total"`
	EnergyFee         int64  `parquet:"energy_fee" gorm:"column:energy_fee"`
	EnergyUsage       int64  `parquet:"energy_usage" gorm:"column:energy_usage"`
	EnergyOriginUsage int64  `parquet:"energy_origin_usage" gorm:"column:energy_origin_usage"`
	NetUsage          int64  `parquet:"net_usage" gorm:"column:net_usage"`
	NetFee            int64  `parquet:"net_fee" gorm:"column:net_fee"`
	Result            uint8  `parquet:"result" gorm:"column:result"`
	SigCount          uint8  `parquet:"sig_count" gorm:"column:sig_count"`
	Method            string `parquet:"method,dict" gorm:"column:method"`
	WithMemo          uint8  `parquet:"with_memo" gorm:"column:with_memo"`
}

// TxArchiveStats holds deterministic aggregates verified before dropping a MySQL table.
type TxArchiveStats struct {
	RowCount  int64
	MinID     uint64
	MaxID     uint64
	MinHeight uint64
	MaxHeight uint64
	FeeSum    int64
}

func (s *TxArchiveStats) observeBatch(rows []TxParquetRow) {
	for i := range rows {
		r := &rows[i]
		if s.RowCount == 0 {
			s.MinID = r.ID
			s.MaxID = r.ID
			s.MinHeight = r.Height
			s.MaxHeight = r.Height
		} else {
			if r.ID < s.MinID {
				s.MinID = r.ID
			}
			if r.ID > s.MaxID {
				s.MaxID = r.ID
			}
			if r.Height < s.MinHeight {
				s.MinHeight = r.Height
			}
			if r.Height > s.MaxHeight {
				s.MaxHeight = r.Height
			}
		}
		s.RowCount++
		s.FeeSum += r.Fee
	}
}

// TxArchiveOptions configures cold Parquet export and hot table compression.
type TxArchiveOptions struct {
	ArchiveDir           string
	HotDays              int
	DynamicDays          int
	StartDate            string
	Days                 int
	Order                string // asc or desc
	BatchSize            int
	Sleep                time.Duration
	RequireSummary       bool
	AutoBackfillResource bool
	Drop                 bool
	VerifyOnly           bool
	CompressHot          bool
	DryRun               bool
	Now                  time.Time
	Logger               *zap.SugaredLogger
}

func (o *TxArchiveOptions) normalize() error {
	if o.Logger == nil {
		o.Logger = zap.NewNop().Sugar()
	}
	if o.Now.IsZero() {
		o.Now = time.Now().UTC()
	} else {
		o.Now = o.Now.UTC()
	}
	if o.ArchiveDir == "" {
		o.ArchiveDir = txArchiveDefaultDir
	}
	absDir, err := filepath.Abs(o.ArchiveDir)
	if err != nil {
		return fmt.Errorf("resolve archive dir %q: %w", o.ArchiveDir, err)
	}
	o.ArchiveDir = absDir
	if o.HotDays <= 0 {
		o.HotDays = txHotRetainDays
	}
	if o.DynamicDays <= 0 {
		o.DynamicDays = txDynamicRetainDays
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 50_000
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
	return nil
}

func (o *TxArchiveOptions) allowedDateSet() map[string]bool {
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

// ArchiveParquetPath returns the deterministic YYYY/transactions_YYMMDD.parquet path.
func ArchiveParquetPath(archiveDir, date string) (string, error) {
	if len(date) != 6 {
		return "", fmt.Errorf("invalid archive date %q", date)
	}
	if _, err := time.Parse("060102", date); err != nil {
		return "", fmt.Errorf("invalid archive date %q: %w", date, err)
	}
	year := "20" + date[:2]
	return filepath.Join(archiveDir, year, txPrefix+date+".parquet"), nil
}

// VerifyTxParquetFile reads every row from a transactions Parquet file and computes exact aggregates.
func VerifyTxParquetFile(path string) (TxArchiveStats, error) {
	var stats TxArchiveStats
	f, err := os.Open(path)
	if err != nil {
		return stats, fmt.Errorf("open parquet %s: %w", path, err)
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return stats, fmt.Errorf("stat parquet %s: %w", path, err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return stats, fmt.Errorf("open parquet footer %s: %w", path, err)
	}

	reader := parquet.NewGenericReader[TxParquetRow](pf)
	defer reader.Close()

	buf := make([]TxParquetRow, 8192)
	for {
		n, err := reader.Read(buf)
		if n > 0 {
			stats.observeBatch(buf[:n])
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return stats, fmt.Errorf("read parquet rows %s: %w", path, err)
		}
	}
	if stats.RowCount != reader.NumRows() {
		return stats, fmt.Errorf("parquet %s row count mismatch: read=%d metadata=%d", path, stats.RowCount, reader.NumRows())
	}
	return stats, nil
}

// RunTxArchive exports finalized >HotDays transactions_YYMMDD tables into ZSTD Parquet,
// verifies exact row/height/fee parity before dropping MySQL tables, and optionally
// compresses Dynamic hot tables between DynamicDays and HotDays.
func RunTxArchive(ctx context.Context, gdb *gorm.DB, opts TxArchiveOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := opts.normalize(); err != nil {
		return err
	}
	if !opts.DryRun && !opts.VerifyOnly {
		if err := gdb.WithContext(ctx).AutoMigrate(
			&models.TxArchiveDay{},
			&models.ResourceTransaction{},
			&models.ResourceTransactionDay{},
		); err != nil {
			return fmt.Errorf("automigrate archive tables: %w", err)
		}
	}

	dateFilter := opts.allowedDateSet()
	if opts.VerifyOnly {
		return verifyArchivedDays(ctx, gdb, dateFilter, opts)
	}

	var namespace string
	if err := gdb.WithContext(ctx).Raw("SELECT CONCAT(@@hostname, ':', @@port, ':', DATABASE())").Scan(&namespace).Error; err != nil {
		return fmt.Errorf("read db namespace: %w", err)
	}

	cursors, err := readTxRetentionCursors(ctx, gdb)
	if err != nil {
		return err
	}
	hotCutoff := time.Date(opts.Now.Year(), opts.Now.Month(), opts.Now.Day(), 0, 0, 0, 0, time.UTC).
		AddDate(0, 0, -opts.HotDays).Format("060102")
	effectiveCutoff, err := transactionRetentionCutoff(hotCutoff, cursors)
	if err != nil {
		return err
	}

	var summaryCompleted map[string]bool
	if opts.RequireSummary {
		summaryCompleted, err = completedSummaryDateSet(ctx, gdb)
		if err != nil {
			return fmt.Errorf("read daily_summary_days: %w", err)
		}
	}
	resourceCompleted, err := completedResourceDateSet(ctx, gdb)
	if err != nil {
		return fmt.Errorf("read resource_transaction_days: %w", err)
	}

	tables, err := listDatedTables(ctx, gdb, txPrefix, dateFilter, opts.Order)
	if err != nil {
		return err
	}

	var archivedCount int
	for _, tbl := range tables {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if tbl.Suffix >= effectiveCutoff {
			if dateFilter != nil {
				opts.Logger.Warnf("Refusing to archive %s: date >= retention cutoff %s", tbl.Name, effectiveCutoff)
			}
			continue
		}
		if opts.RequireSummary && !summaryCompleted[tbl.Suffix] {
			opts.Logger.Warnf("Skipping %s: missing from daily_summary_days", tbl.Name)
			continue
		}
		if !resourceCompleted[tbl.Suffix] && !opts.AutoBackfillResource {
			opts.Logger.Warnf("Skipping %s: missing from resource_transaction_days", tbl.Name)
			continue
		}

		finalPath, err := ArchiveParquetPath(opts.ArchiveDir, tbl.Suffix)
		if err != nil {
			return err
		}
		if opts.DryRun {
			opts.Logger.Infof("[dry-run] Would archive %s (size=%.1f MB) -> %s (drop=%v, backfill_resource=%v)",
				tbl.Name, tbl.SizeMB, finalPath, opts.Drop, !resourceCompleted[tbl.Suffix])
			continue
		}

		if err := withCompactDateLock(ctx, gdb, namespace, tbl.Suffix, opts.Logger, func(conn *gorm.DB) error {
			if !resourceCompleted[tbl.Suffix] {
				if err := backfillResourceTransactionsForDateDB(conn, opts.Logger, tbl.Suffix); err != nil {
					return err
				}
				resourceCompleted[tbl.Suffix] = true
			}
			return exportAndDropTxTable(ctx, conn, tbl, finalPath, opts)
		}); err != nil {
			return err
		}
		archivedCount++
		if err := sleepWithContext(ctx, opts.Sleep); err != nil {
			return err
		}
	}

	if opts.CompressHot {
		if opts.DryRun {
			opts.Logger.Infof("[dry-run] Would compress Dynamic %s* tables older than %dd", txPrefix, opts.DynamicDays)
		} else {
			if _, err := reconcileTxCompressionDB(ctx, gdb, opts.Logger, opts.DynamicDays, opts.HotDays, cursors[models.TrackingDateKey], 0, opts.Sleep); err != nil {
				return err
			}
		}
	}

	opts.Logger.Infof("Tx archive finished: archived=%d cutoff=%s", archivedCount, effectiveCutoff)
	return nil
}

func readTxRetentionCursors(ctx context.Context, gdb *gorm.DB) (map[string]string, error) {
	var meta []models.Meta
	if err := gdb.WithContext(ctx).Where("`key` IN ?", []string{
		models.TrackingDateKey, models.FlushedDateKey, models.CountedDateKey, models.CountedWeekKey,
	}).Find(&meta).Error; err != nil {
		return nil, fmt.Errorf("read retention cursors: %w", err)
	}
	cursors := make(map[string]string, len(meta))
	for _, row := range meta {
		cursors[row.Key] = row.Val
	}
	return cursors, nil
}

func completedResourceDateSet(ctx context.Context, gdb *gorm.DB) (map[string]bool, error) {
	var dates []string
	if err := gdb.WithContext(ctx).Table("resource_transaction_days").Pluck("tx_date", &dates).Error; err != nil {
		return nil, err
	}
	set := make(map[string]bool, len(dates))
	for _, d := range dates {
		set[d] = true
	}
	return set, nil
}

func exportAndDropTxTable(ctx context.Context, gdb *gorm.DB, tbl tableSizeInfo, finalPath string, opts TxArchiveOptions) error {
	start := time.Now()
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		return fmt.Errorf("create archive directory for %s: %w", finalPath, err)
	}
	tmpPath := finalPath + ".tmp"
	_ = os.Remove(tmpPath)

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create temp parquet %s: %w", tmpPath, err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	writer := parquet.NewGenericWriter[TxParquetRow](
		f,
		parquet.Compression(&parquet.Zstd),
		parquet.MaxRowsPerRowGroup(txParquetRowGroup),
	)

	selectSQL := "SELECT id, " +
		"COALESCE(height, 0) AS height, " +
		"COALESCE(`index`, 0) AS `index`, " +
		"COALESCE(type, 0) AS type, " +
		"COALESCE(name, '') AS name, " +
		"COALESCE(owner_addr, '') AS owner_addr, " +
		"COALESCE(from_addr, '') AS from_addr, " +
		"COALESCE(to_addr, '') AS to_addr, " +
		"COALESCE(amount, '0') AS amount, " +
		"COALESCE(fee, 0) AS fee, " +
		"COALESCE(energy_total, 0) AS energy_total, " +
		"COALESCE(energy_fee, 0) AS energy_fee, " +
		"COALESCE(energy_usage, 0) AS energy_usage, " +
		"COALESCE(energy_origin_usage, 0) AS energy_origin_usage, " +
		"COALESCE(net_usage, 0) AS net_usage, " +
		"COALESCE(net_fee, 0) AS net_fee, " +
		"COALESCE(result, 0) AS result, " +
		"COALESCE(sig_count, 0) AS sig_count, " +
		"COALESCE(method, '') AS method, " +
		"COALESCE(with_memo, 0) AS with_memo " +
		"FROM `" + tbl.Name + "` WHERE id > ? ORDER BY id ASC LIMIT ?"

	var (
		streamed TxArchiveStats
		lastID   uint64
		batch    []TxParquetRow
	)
	for {
		if ctx.Err() != nil {
			_ = writer.Close()
			_ = f.Close()
			return ctx.Err()
		}
		batch = batch[:0]
		if err := gdb.WithContext(ctx).Raw(selectSQL, lastID, opts.BatchSize).Scan(&batch).Error; err != nil {
			_ = writer.Close()
			_ = f.Close()
			return fmt.Errorf("stream %s after id %d: %w", tbl.Name, lastID, err)
		}
		if len(batch) == 0 {
			break
		}
		if _, err := writer.Write(batch); err != nil {
			_ = writer.Close()
			_ = f.Close()
			return fmt.Errorf("write parquet batch for %s: %w", tbl.Name, err)
		}
		streamed.observeBatch(batch)
		lastID = batch[len(batch)-1].ID
		if len(batch) < opts.BatchSize {
			break
		}
	}

	if err := writer.Close(); err != nil {
		_ = f.Close()
		return fmt.Errorf("close parquet writer %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync parquet %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close parquet file %s: %w", tmpPath, err)
	}

	// Verify table count/id bounds did not change while streaming.
	type boundsRow struct {
		Cnt   int64  `gorm:"column:cnt"`
		MinID uint64 `gorm:"column:min_id"`
		MaxID uint64 `gorm:"column:max_id"`
	}
	var bounds boundsRow
	if err := gdb.WithContext(ctx).Raw(
		"SELECT COUNT(*) AS cnt, COALESCE(MIN(id), 0) AS min_id, COALESCE(MAX(id), 0) AS max_id FROM `"+tbl.Name+"`",
	).Scan(&bounds).Error; err != nil {
		return fmt.Errorf("verify bounds %s: %w", tbl.Name, err)
	}
	if bounds.Cnt != streamed.RowCount || bounds.MinID != streamed.MinID || bounds.MaxID != streamed.MaxID {
		return fmt.Errorf("parity bounds mismatch for %s: mysql=(cnt=%d min=%d max=%d) streamed=(cnt=%d min=%d max=%d)",
			tbl.Name, bounds.Cnt, bounds.MinID, bounds.MaxID, streamed.RowCount, streamed.MinID, streamed.MaxID)
	}

	verified, err := VerifyTxParquetFile(tmpPath)
	if err != nil {
		return fmt.Errorf("verify parquet %s: %w", tmpPath, err)
	}
	if verified != streamed {
		return fmt.Errorf("parity mismatch after read-back for %s: streamed=%+v verified=%+v", tbl.Name, streamed, verified)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("rename parquet %s -> %s: %w", tmpPath, finalPath, err)
	}
	cleanupTmp = false

	st, err := os.Stat(finalPath)
	if err != nil {
		return fmt.Errorf("stat archived parquet %s: %w", finalPath, err)
	}

	rec := models.TxArchiveDay{
		TxDate:        tbl.Suffix,
		ParquetPath:   finalPath,
		RowCount:      verified.RowCount,
		MinID:         verified.MinID,
		MaxID:         verified.MaxID,
		MinHeight:     verified.MinHeight,
		MaxHeight:     verified.MaxHeight,
		FeeSum:        verified.FeeSum,
		FileSizeBytes: st.Size(),
		ArchivedAt:    time.Now().UTC(),
	}
	if err := gdb.WithContext(ctx).Save(&rec).Error; err != nil {
		return fmt.Errorf("save tx_archive_days %s: %w", tbl.Suffix, err)
	}

	parquetMB := float64(st.Size()) / 1024.0 / 1024.0
	if opts.Drop {
		if err := gdb.WithContext(ctx).Exec("DROP TABLE IF EXISTS `" + tbl.Name + "`").Error; err != nil {
			return fmt.Errorf("drop archived table %s: %w", tbl.Name, err)
		}
	}

	opts.Logger.Infof("Archived %s: rows=%d size=%.1f MB -> %.1f MB (dropped=%v, elapsed=%s) path=%s",
		tbl.Name, verified.RowCount, tbl.SizeMB, parquetMB, opts.Drop, time.Since(start).Round(time.Millisecond), finalPath)
	return nil
}

func verifyArchivedDays(ctx context.Context, gdb *gorm.DB, dateFilter map[string]bool, opts TxArchiveOptions) error {
	var rows []models.TxArchiveDay
	orderClause := "tx_date ASC"
	if opts.Order == "desc" {
		orderClause = "tx_date DESC"
	}
	if err := gdb.WithContext(ctx).Order(orderClause).Find(&rows).Error; err != nil {
		return fmt.Errorf("list tx_archive_days: %w", err)
	}
	var verified int
	for _, rec := range rows {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if dateFilter != nil && !dateFilter[rec.TxDate] {
			continue
		}
		st, err := os.Stat(rec.ParquetPath)
		if err != nil {
			return fmt.Errorf("stat archived %s (%s): %w", rec.TxDate, rec.ParquetPath, err)
		}
		if st.Size() != rec.FileSizeBytes {
			return fmt.Errorf("file size mismatch for %s: disk=%d meta=%d", rec.TxDate, st.Size(), rec.FileSizeBytes)
		}
		stats, err := VerifyTxParquetFile(rec.ParquetPath)
		if err != nil {
			return err
		}
		want := TxArchiveStats{
			RowCount:  rec.RowCount,
			MinID:     rec.MinID,
			MaxID:     rec.MaxID,
			MinHeight: rec.MinHeight,
			MaxHeight: rec.MaxHeight,
			FeeSum:    rec.FeeSum,
		}
		if stats != want {
			return fmt.Errorf("verify mismatch for %s: parquet=%+v meta=%+v", rec.TxDate, stats, want)
		}
		verified++
		opts.Logger.Infof("Verified archive %s: rows=%d size=%.1f MB", rec.TxDate, stats.RowCount, float64(st.Size())/1024/1024)
	}
	opts.Logger.Infof("Verified %d archived tx days", verified)
	return nil
}

func reconcileTxCompressionDB(ctx context.Context, gdb *gorm.DB, log *zap.SugaredLogger, dynamicDays, hotDays int, excludeDate string, maxTables int, sleep time.Duration) (int, error) {
	if log == nil {
		log = zap.NewNop().Sugar()
	}
	now := time.Now().UTC()
	dynamicCutoff := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).
		AddDate(0, 0, -dynamicDays).Format("060102")
	hotCutoff := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).
		AddDate(0, 0, -hotDays).Format("060102")

	type rowInfo struct {
		TableName string  `gorm:"column:table_name"`
		RowFormat string  `gorm:"column:row_format"`
		SizeMB    float64 `gorm:"column:mb"`
	}
	var rows []rowInfo
	if err := gdb.WithContext(ctx).Raw(
		"SELECT t.table_name, t.row_format, "+
			"COALESCE(ROUND(COALESCE(s.file_size, t.data_length + t.index_length) / 1024 / 1024, 1), 0) AS mb "+
			"FROM information_schema.tables t "+
			"LEFT JOIN information_schema.innodb_tablespaces s ON s.name = CONCAT(t.table_schema, '/', t.table_name) "+
			"WHERE t.table_schema = DATABASE() AND t.table_type = 'BASE TABLE' "+
			"AND t.table_name LIKE 'transactions\\_%' AND t.row_format <> 'Compressed' "+
			"ORDER BY t.table_name DESC",
	).Scan(&rows).Error; err != nil {
		return 0, fmt.Errorf("list uncompressed tx tables: %w", err)
	}

	var candidates []struct {
		name   string
		suffix string
		sizeMB float64
	}
	for _, r := range rows {
		if !strings.HasPrefix(r.TableName, txPrefix) {
			continue
		}
		suffix := strings.TrimPrefix(r.TableName, txPrefix)
		if len(suffix) != 6 || suffix == excludeDate {
			continue
		}
		if _, err := time.Parse("060102", suffix); err != nil {
			continue
		}
		if suffix < dynamicCutoff && suffix >= hotCutoff {
			candidates = append(candidates, struct {
				name   string
				suffix string
				sizeMB float64
			}{name: r.TableName, suffix: suffix, sizeMB: r.SizeMB})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].suffix > candidates[j].suffix
	})

	compressed := 0
	for _, c := range candidates {
		if ctx.Err() != nil {
			return compressed, ctx.Err()
		}
		if maxTables > 0 && compressed >= maxTables {
			break
		}
		start := time.Now()
		if err := gdb.WithContext(ctx).Exec(
			"ALTER TABLE `" + c.name + "` ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8",
		).Error; err != nil {
			return compressed, fmt.Errorf("compress %s: %w", c.name, err)
		}
		afterMB := tableSizeMB(ctx, gdb, c.name)
		log.Infof("Compressed hot %s: size %.1f MB -> %.1f MB in %s",
			c.name, c.sizeMB, afterMB, time.Since(start).Round(time.Millisecond))
		compressed++
		if err := sleepWithContext(ctx, sleep); err != nil {
			return compressed, err
		}
	}
	return compressed, nil
}
