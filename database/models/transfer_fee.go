package models

import "time"

// TransferFeeStatistic stores periodic multi-chain USDT transfer fee estimates
// (in USD) sampled every 2 minutes, replacing the standalone psm-monitor service.
type TransferFeeStatistic struct {
	ID                 uint      `gorm:"primaryKey" json:"-"`
	TrackedAt          time.Time `gorm:"type:datetime(3);index;not null" json:"-"`
	TronLowPrice       float64   `json:"tronLowPrice"`
	TronHighPrice      float64   `json:"tronHighPrice"`
	EthLowPrice        float64   `json:"ethLowPrice"`
	EthHighPrice       float64   `json:"ethHighPrice"`
	BscLowPrice        float64   `json:"bscLowPrice"`
	BscHighPrice       float64   `json:"bscHighPrice"`
	PolygonLowPrice    float64   `json:"polygonLowPrice"`
	PolygonHighPrice   float64   `json:"polygonHighPrice"`
	AvalancheLowPrice  float64   `json:"avalancheLowPrice"`
	AvalancheHighPrice float64   `json:"avalancheHighPrice"`
	SolanaLowPrice     float64   `json:"solanaLowPrice"`
	SolanaHighPrice    float64   `json:"solanaHighPrice"`
}

func (s *TransferFeeStatistic) HasData() bool {
	if s == nil {
		return false
	}
	return s.TronLowPrice > 0 || s.TronHighPrice > 0 ||
		s.EthLowPrice > 0 || s.EthHighPrice > 0 ||
		s.BscLowPrice > 0 || s.BscHighPrice > 0 ||
		s.PolygonLowPrice > 0 || s.PolygonHighPrice > 0 ||
		s.AvalancheLowPrice > 0 || s.AvalancheHighPrice > 0 ||
		s.SolanaLowPrice > 0 || s.SolanaHighPrice > 0
}
