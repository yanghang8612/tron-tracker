package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"tron-tracker/config"
	"tron-tracker/database"
	trackerlog "tron-tracker/log"
	"tron-tracker/net"
)

// Usage:
//
//	go run ./cmd/summary-backfill -start 261123 -days 7 -config /data/tracker/config.toml
func main() {
	startFlag := flag.String("start", "", "first date to backfill, YYMMDD")
	daysFlag := flag.Int("days", 1, "number of consecutive finalized days")
	configFlag := flag.String("config", "./config.toml", "path to config.toml")
	skipExistingFlag := flag.Bool("skip-existing", true, "skip dates already marked complete in daily_summary_days")
	flag.Parse()

	start, err := time.ParseInLocation("060102", *startFlag, time.Local)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid -start %q (want YYMMDD): %v\n", *startFlag, err)
		os.Exit(2)
	}
	if *daysFlag < 1 {
		fmt.Fprintln(os.Stderr, "-days must be positive")
		os.Exit(2)
	}

	cfg := config.LoadConfigFrom(*configFlag)
	net.Init(&cfg.Net)
	trackerlog.Init(&cfg.Log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db := database.New(&cfg.DB)
	if err := db.BackfillDailySummaries(ctx, start, *daysFlag, *skipExistingFlag); err != nil {
		fmt.Fprintf(os.Stderr, "summary backfill failed: %v\n", err)
		os.Exit(1)
	}
}
