package database

import (
	"fmt"
	"strings"
	"time"

	"tron-tracker/config"
	"tron-tracker/database/models"
	"tron-tracker/net"
)

const transferFeeAvgSelect = "" +
	"COALESCE(AVG(CASE WHEN tron_low_price > 0 THEN tron_low_price END), 0) AS tron_low_price, " +
	"COALESCE(AVG(CASE WHEN tron_high_price > 0 THEN tron_high_price END), 0) AS tron_high_price, " +
	"COALESCE(AVG(CASE WHEN eth_low_price > 0 THEN eth_low_price END), 0) AS eth_low_price, " +
	"COALESCE(AVG(CASE WHEN eth_high_price > 0 THEN eth_high_price END), 0) AS eth_high_price, " +
	"COALESCE(AVG(CASE WHEN bsc_low_price > 0 THEN bsc_low_price END), 0) AS bsc_low_price, " +
	"COALESCE(AVG(CASE WHEN bsc_high_price > 0 THEN bsc_high_price END), 0) AS bsc_high_price, " +
	"COALESCE(AVG(CASE WHEN polygon_low_price > 0 THEN polygon_low_price END), 0) AS polygon_low_price, " +
	"COALESCE(AVG(CASE WHEN polygon_high_price > 0 THEN polygon_high_price END), 0) AS polygon_high_price, " +
	"COALESCE(AVG(CASE WHEN avalanche_low_price > 0 THEN avalanche_low_price END), 0) AS avalanche_low_price, " +
	"COALESCE(AVG(CASE WHEN avalanche_high_price > 0 THEN avalanche_high_price END), 0) AS avalanche_high_price, " +
	"COALESCE(AVG(CASE WHEN solana_low_price > 0 THEN solana_low_price END), 0) AS solana_low_price, " +
	"COALESCE(AVG(CASE WHEN solana_high_price > 0 THEN solana_high_price END), 0) AS solana_high_price"

func (db *RawDB) SaveTransferFeeStatistic(stat *models.TransferFeeStatistic) error {
	if stat == nil {
		return nil
	}
	if stat.TrackedAt.IsZero() {
		stat.TrackedAt = time.Now().UTC()
	}
	if err := db.db.Create(stat).Error; err != nil {
		return fmt.Errorf("save transfer fee statistic: %w", err)
	}
	return nil
}

// GetTransferFeeAverageByRange returns per-chain average transfer fees over [start, end),
// excluding zero (failed) samples per column.
func (db *RawDB) GetTransferFeeAverageByRange(start, end time.Time) (*models.TransferFeeStatistic, error) {
	var avg models.TransferFeeStatistic
	if !end.After(start) {
		return &avg, nil
	}

	err := db.db.Model(&models.TransferFeeStatistic{}).
		Select(transferFeeAvgSelect).
		Where("tracked_at >= ? AND tracked_at < ?", start, end).
		Scan(&avg).Error
	if err != nil {
		return nil, fmt.Errorf("query transfer fee average [%s, %s): %w",
			start.Format(time.RFC3339), end.Format(time.RFC3339), err)
	}
	return &avg, nil
}

// GetTransferFeeAverageByDateDays returns per-chain average transfer fees over
// [startDate 00:00:00 UTC, startDate+days 00:00:00 UTC).
func (db *RawDB) GetTransferFeeAverageByDateDays(startDate time.Time, days int) (*models.TransferFeeStatistic, error) {
	if days <= 0 {
		return &models.TransferFeeStatistic{}, nil
	}
	start := time.Date(startDate.Year(), startDate.Month(), startDate.Day(), 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, days)
	return db.GetTransferFeeAverageByRange(start, end)
}

func (db *RawDB) DoTransferFeeStatistics(cfg *config.TransferFeeConfig) error {
	stat, err := net.FetchTransferFeeSnapshot(cfg)
	if err != nil {
		db.logger.Errorf("Fetch transfer fee snapshot error: [%s]", err.Error())
		return err
	}
	if err := db.SaveTransferFeeStatistic(stat); err != nil {
		db.logger.Errorf("Save transfer fee statistic error: [%s]", err.Error())
		return err
	}
	return nil
}

func (db *RawDB) ReportTransferFee(cfg *config.TransferFeeConfig) error {
	if cfg == nil || strings.TrimSpace(cfg.SlackWebhook) == "" {
		db.logger.Warn("Transfer fee slack webhook is empty, skip reporting")
		return nil
	}

	now := time.Now().UTC()
	dayAvg, err := db.GetTransferFeeAverageByRange(now.AddDate(0, 0, -1), now)
	if err != nil {
		return err
	}
	weekAvg, err := db.GetTransferFeeAverageByRange(now.AddDate(0, 0, -7), now)
	if err != nil {
		return err
	}

	msg := net.FormatTransferFeeReport(dayAvg, weekAvg)
	if !net.ReportSlackMessageToWebhookWithResult(cfg.SlackWebhook, net.SlackMessage{Text: msg}) {
		return fmt.Errorf("failed to send transfer fee report to slack")
	}
	return nil
}
