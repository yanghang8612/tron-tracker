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
//	go run ./cmd/exchange-cleanup -config /data/tracker/config.toml            # dry-run (default)
//	go run ./cmd/exchange-cleanup -config /data/tracker/config.toml -apply     # execute cleanup (stop tracker.service first)
func main() {
	configFlag := flag.String("config", "./config.toml", "path to config.toml")
	applyFlag := flag.Bool("apply", false, "apply mutations to MySQL (default is read-only dry-run)")
	batchFlag := flag.Int("batch", 5000, "keyset batch size for charger_backups scan and updates")
	sleepMSFlag := flag.Int("sleep-ms", 20, "sleep milliseconds between write batches")
	flag.Parse()

	cfg := config.LoadConfigFrom(*configFlag)
	log := newStdoutLogger().Named("[exchange-cleanup]")
	defer func() { _ = log.Sync() }()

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

	report, err := database.RunExchangeCleanup(ctx, gdb, database.ExchangeCleanupOptions{
		DryRun:    !*applyFlag,
		BatchSize: *batchFlag,
		Sleep:     time.Duration(*sleepMSFlag) * time.Millisecond,
		Logger:    log,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "exchange-cleanup failed: %v\n", err)
		os.Exit(1)
	}

	mode := "DRY-RUN"
	if !report.DryRun {
		mode = "APPLIED"
	}
	fmt.Printf("\n=== Exchange Cleanup Summary (%s) ===\n", mode)
	fmt.Printf("Exchanges scanned: %d | Empty rows: %d | Rename groups: %d\n",
		report.TotalExchanges, len(report.EmptyExchanges), len(report.RenamedExchanges))
	for _, e := range report.EmptyExchanges {
		fmt.Printf("  [empty] id=%d address=%s name=%q origin=%q\n", e.ID, e.Address, e.Name, e.OriginName)
	}
	for _, r := range report.RenamedExchanges {
		fmt.Printf("  [rename] %q -> %q (rows=%d)\n", r.OldName, r.NewName, r.Count)
	}
	fmt.Printf("Backups scanned: %d | Unfaked: %d | Skipped(addr=%d, real_conflict=%d, exchange_addr=%d)\n",
		report.ScannedBackups, report.UnfakedTotal, report.SkippedAddrBackups, report.SkippedRealConflict, report.SkippedExchangeAddr)
	for _, u := range report.UnfakedByExchange {
		fmt.Printf("  [unfake] %-20s : %d\n", u.Exchange, u.Count)
	}
	for _, p := range report.UnfakedByPair {
		fmt.Printf("  [pair]   %q <-> %q => %q (%d)\n", p.OldExchange, p.BackupName, p.Target, p.Count)
	}
}
