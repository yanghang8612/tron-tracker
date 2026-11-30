package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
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
//	go run ./cmd/stats-compact -config /data/tracker/config.toml -tables totals,to,user_token,from
func main() {
	configFlag := flag.String("config", "./config.toml", "path to config.toml")
	startFlag := flag.String("start", "", "optional first YYMMDD date")
	daysFlag := flag.Int("days", 1, "number of consecutive days starting from -start")
	tablesFlag := flag.String("tables", "totals,to,user_token,from", "comma-separated phases: totals,to,user_token,from")
	hotDaysFlag := flag.Int("hot-days", 30, "uncompressed hot window for from_stats_ and user_token_stats_")
	toRetainDaysFlag := flag.Int("to-retain-days", 60, "days of to_stats_ tables to retain")
	requireSummaryFlag := flag.Bool("require-summary", true, "require date in daily_summary_days before compacting from_stats_")
	batchFlag := flag.Uint64("batch", 100000, "id chunk size per INSERT..SELECT")
	orderFlag := flag.String("order", "asc", "date processing order: asc or desc")
	sleepMSFlag := flag.Int("sleep-ms", 500, "sleep milliseconds between tables")
	dryRunFlag := flag.Bool("dry-run", false, "log planned operations without modifying tables")
	flag.Parse()

	cfg := config.LoadConfigFrom(*configFlag)
	log := newStdoutLogger().Named("[stats-compact]")
	defer func() { _ = log.Sync() }()

	tables := make(map[string]bool)
	for _, part := range strings.Split(*tablesFlag, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			tables[part] = true
		}
	}

	validTokens := make([]string, 0, len(cfg.DB.ValidTokens)+1)
	seen := make(map[string]bool, len(cfg.DB.ValidTokens)+1)
	validTokens = append(validTokens, "TRX")
	seen["TRX"] = true
	for _, pair := range cfg.DB.ValidTokens {
		if len(pair) == 0 || pair[0] == "" || seen[pair[0]] {
			continue
		}
		seen[pair[0]] = true
		validTokens = append(validTokens, pair[0])
	}

	// Open GORM directly without database.New so stats-compact does not preload
	// 47M+ chargers (~2.8 GB RSS) during background maintenance.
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

	opts := database.StatsCompactOptions{
		StartDate:      *startFlag,
		Days:           *daysFlag,
		Tables:         tables,
		HotDays:        *hotDaysFlag,
		ToRetainDays:   *toRetainDaysFlag,
		RequireSummary: *requireSummaryFlag,
		ValidTokens:    validTokens,
		BatchSize:      *batchFlag,
		DryRun:         *dryRunFlag,
		Order:          *orderFlag,
		Sleep:          time.Duration(*sleepMSFlag) * time.Millisecond,
		Logger:         log,
	}
	if err := database.RunStatsCompaction(ctx, gdb, opts); err != nil {
		fmt.Fprintf(os.Stderr, "stats compaction failed: %v\n", err)
		os.Exit(1)
	}
}
