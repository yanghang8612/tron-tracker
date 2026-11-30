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
//	go run ./cmd/chargers-compact -config /data/tracker/config.toml -mode prepare
func main() {
	configFlag := flag.String("config", "./config.toml", "path to config.toml")
	modeFlag := flag.String("mode", "status", "action: prepare, swap, abort, status")
	batchFlag := flag.Uint64("batch", 100000, "id batch size during prepare")
	sleepMSFlag := flag.Int("sleep-ms", 50, "sleep milliseconds between batches during prepare")
	dropOldFlag := flag.Bool("drop-old", false, "drop _compact_old_chargers immediately after swap")
	flag.Parse()

	cfg := config.LoadConfigFrom(*configFlag)
	log := newStdoutLogger().Named("[chargers-compact]")
	defer func() { _ = log.Sync() }()

	// Connect directly without database.New so 47M+ chargers are never preloaded into RAM.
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

	opts := database.ChargersCompactOptions{
		BatchSize: *batchFlag,
		Sleep:     time.Duration(*sleepMSFlag) * time.Millisecond,
		DropOld:   *dropOldFlag,
		Logger:    log,
	}

	switch *modeFlag {
	case "prepare":
		err = database.PrepareChargersCompaction(ctx, gdb, opts)
	case "swap":
		err = database.SwapChargersCompaction(ctx, gdb, opts)
	case "abort":
		err = database.AbortChargersCompaction(ctx, gdb, opts)
	case "status":
		err = database.LogChargersCompactionStatus(ctx, gdb, opts)
	default:
		fmt.Fprintf(os.Stderr, "invalid -mode %q (want prepare, swap, abort, status)\n", *modeFlag)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "chargers-compact %s failed: %v\n", *modeFlag, err)
		os.Exit(1)
	}
}
