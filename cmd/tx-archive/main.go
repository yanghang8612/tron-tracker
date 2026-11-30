package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"tron-tracker/config"
	"tron-tracker/database"
)

func newStdoutLogger() *zap.SugaredLogger {
	cfg := zap.NewProductionConfig()
	cfg.Encoding = "console"
	cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	cfg.OutputPaths = []string{"stdout"}
	cfg.ErrorOutputPaths = []string{"stderr"}
	l, err := cfg.Build()
	if err != nil {
		return zap.NewExample().Sugar()
	}
	return l.Sugar()
}

// Usage:
//
//	go run ./cmd/tx-archive -config /data/tracker/config.toml -hot-days 60 -dynamic-days 14 -compress-hot=true
func main() {
	configFlag := flag.String("config", "./config.toml", "path to config.toml")
	archiveDirFlag := flag.String("archive-dir", "", "directory for ZSTD Parquet files (defaults to config tx_archive_dir)")
	startFlag := flag.String("start", "", "optional first YYMMDD date")
	daysFlag := flag.Int("days", 1, "number of consecutive days starting from -start")
	hotDaysFlag := flag.Int("hot-days", 60, "days of transactions_* tables to keep hot in MySQL")
	dynamicDaysFlag := flag.Int("dynamic-days", 14, "days of hot transactions_* tables to keep uncompressed Dynamic")
	orderFlag := flag.String("order", "asc", "date processing order: asc or desc")
	batchFlag := flag.Int("batch", 50000, "rows fetched per MySQL batch during Parquet export")
	sleepMSFlag := flag.Int("sleep-ms", 200, "sleep milliseconds between tables")
	requireSummaryFlag := flag.Bool("require-summary", true, "require date in daily_summary_days before archiving")
	autoBackfillResourceFlag := flag.Bool("auto-backfill-resource", true, "backfill missing resource_transaction_days before dropping table")
	dropFlag := flag.Bool("drop", true, "drop MySQL transactions_YYMMDD table after Parquet verification")
	verifyOnlyFlag := flag.Bool("verify-only", false, "verify existing archived Parquet files against tx_archive_days")
	compressHotFlag := flag.Bool("compress-hot", false, "compress Dynamic hot transactions_* tables between dynamic-days and hot-days")
	dryRunFlag := flag.Bool("dry-run", false, "log planned operations without writing or dropping")
	flag.Parse()

	cfg := config.LoadConfigFrom(*configFlag)
	log := newStdoutLogger().Named("[tx-archive]")
	defer func() { _ = log.Sync() }()

	archiveDir := *archiveDirFlag
	if archiveDir == "" {
		archiveDir = cfg.DB.TxArchiveDir
	}

	// Open GORM directly without database.New so tx-archive does not preload
	// 47M+ chargers (~2.8 GB RSS) during background archival.
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		cfg.DB.User, cfg.DB.Password, cfg.DB.Host, cfg.DB.DB)
	gdb, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
		SkipDefaultTransaction: true,
		Logger:                 logger.Discard,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "open db: %v\n", err)
		os.Exit(1)
	}
	if sqlDB, err := gdb.DB(); err == nil {
		defer sqlDB.Close()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts := database.TxArchiveOptions{
		ArchiveDir:           archiveDir,
		HotDays:              *hotDaysFlag,
		DynamicDays:          *dynamicDaysFlag,
		StartDate:            *startFlag,
		Days:                 *daysFlag,
		Order:                *orderFlag,
		BatchSize:            *batchFlag,
		Sleep:                time.Duration(*sleepMSFlag) * time.Millisecond,
		RequireSummary:       *requireSummaryFlag,
		AutoBackfillResource: *autoBackfillResourceFlag,
		Drop:                 *dropFlag,
		VerifyOnly:           *verifyOnlyFlag,
		CompressHot:          *compressHotFlag,
		DryRun:               *dryRunFlag,
		Logger:               log,
	}
	if err := database.RunTxArchive(ctx, gdb, opts); err != nil {
		fmt.Fprintf(os.Stderr, "tx archive failed: %v\n", err)
		os.Exit(1)
	}
}
