package models

import "tron-tracker/database/models/types"

// DailySummaryDay records that a finalized date has been projected into all
// daily summary read-model tables. Reads fall back to raw/per-day tables until
// a date is recorded here.
type DailySummaryDay struct {
	TxDate string `gorm:"column:tx_date;size:6;primaryKey"`
}

// DailyCollectEnergyProvider stores pre-aggregated daily ENERGY delegations
// (type 157, result = 1) targeting non-fake exchange charger addresses.
type DailyCollectEnergyProvider struct {
	TxDate          string `gorm:"column:tx_date;size:6;primaryKey;autoIncrement:false"`
	Exchange        string `gorm:"column:exchange;size:128;primaryKey;autoIncrement:false"`
	Provider        string `gorm:"column:provider;size:34;primaryKey;autoIncrement:false"`
	TxCount         int64  `gorm:"column:tx_count;not null"`
	DelegatedAmount string `gorm:"column:delegated_amount;type:decimal(65,0);not null"`
}

// DailyTokenAmountBucket stores per-day token transfer counts, fees, stake
// energy, and clamped raw amounts grouped by LENGTH(amount).
type DailyTokenAmountBucket struct {
	TxDate      string `gorm:"column:tx_date;size:6;primaryKey;autoIncrement:false"`
	Token       string `gorm:"column:token;size:34;primaryKey;autoIncrement:false"`
	DigitLen    uint8  `gorm:"column:digit_len;primaryKey;autoIncrement:false"`
	TxCount     int64  `gorm:"column:tx_count;not null"`
	Fee         int64  `gorm:"column:fee;not null"`
	StakeEnergy int64  `gorm:"column:stake_energy;not null"`
	Amount      string `gorm:"column:amount;type:decimal(65,0);not null"`
}

// DailyTypeFeeStat stores per-day transaction counts and burned fees grouped
// by raw stored transaction type (excluding synthesized TransferType 255).
type DailyTypeFeeStat struct {
	TxDate  string `gorm:"column:tx_date;size:6;primaryKey;autoIncrement:false"`
	TxType  uint8  `gorm:"column:tx_type;primaryKey;autoIncrement:false"`
	TxCount int64  `gorm:"column:tx_count;not null"`
	Fee     int64  `gorm:"column:fee;not null"`
}

// DailyAddrActivityStat stores daily network address-activity scalars.
type DailyAddrActivityStat struct {
	TxDate             string `gorm:"column:tx_date;size:6;primaryKey"`
	FromAddrCount      int64  `gorm:"column:from_addr_count;not null"`
	AddrTxMedian       int64  `gorm:"column:addr_tx_median;not null"`
	ChargerActiveCount int64  `gorm:"column:charger_active_count;not null"`
	TrxTransferCount   int64  `gorm:"column:trx_transfer_count;not null"`
	TrxAmount          string `gorm:"column:trx_amount;type:decimal(65,0);not null"`
}

// DailyNetworkTotal stores network-wide daily totals per direction ("from"/"to").
type DailyNetworkTotal struct {
	TxDate        string `gorm:"column:tx_date;size:6;primaryKey;autoIncrement:false"`
	Direction     string `gorm:"column:direction;size:4;primaryKey;autoIncrement:false"`
	Fee           int64  `gorm:"column:fee;not null"`
	EnergyTotal   int64  `gorm:"column:energy_total;not null"`
	TxTotal       int64  `gorm:"column:tx_total;not null"`
	TRXTotal      int64  `gorm:"column:trx_total;not null"`
	SmallTRXTotal int64  `gorm:"column:small_trx_total;not null"`
	TRC10Total    int64  `gorm:"column:trc10_total;not null"`
	USDTTotal     int64  `gorm:"column:usdt_total;not null"`
}

// DailyAddressTopN stores the daily top-N addresses per direction and metric.
type DailyAddressTopN struct {
	TxDate    string `gorm:"column:tx_date;size:6;primaryKey;autoIncrement:false"`
	Direction string `gorm:"column:direction;size:4;primaryKey;autoIncrement:false"`
	Metric    string `gorm:"column:metric;size:20;primaryKey;autoIncrement:false"`
	RankNum   uint16 `gorm:"column:rank_num;primaryKey;autoIncrement:false"`
	Address   string `gorm:"column:address;size:34;not null"`
	Value     int64  `gorm:"column:value;not null"`
}

func (DailyAddressTopN) TableName() string {
	return "daily_address_top_n"
}

// DailyTotalStatistic stores the full network-wide daily UserStatistic total row
// ("total") so /total_statistics stays fast and retains full multi-year history
// independent of from_stats_YYMMDD table retention.
type DailyTotalStatistic struct {
	TxDate            string              `gorm:"column:tx_date;size:6;primaryKey"`
	Fee               int64               `gorm:"column:fee;not null;default:0"`
	EnergyTotal       int64               `gorm:"column:energy_total;not null;default:0"`
	EnergyFee         int64               `gorm:"column:energy_fee;not null;default:0"`
	EnergyUsage       int64               `gorm:"column:energy_usage;not null;default:0"`
	EnergyOriginUsage int64               `gorm:"column:energy_origin_usage;not null;default:0"`
	NetUsage          int64               `gorm:"column:net_usage;not null;default:0"`
	NetFee            int64               `gorm:"column:net_fee;not null;default:0"`
	TxTotal           int64               `gorm:"column:tx_total;not null;default:0"`
	TRXTotal          int64               `gorm:"column:trx_total;not null;default:0"`
	SmallTRXTotal     int64               `gorm:"column:small_trx_total;not null;default:0"`
	TRC10Total        int64               `gorm:"column:trc10_total;not null;default:0"`
	TRC20Total        int64               `gorm:"column:trc20_total;not null;default:0"`
	SCTotal           int64               `gorm:"column:sc_total;not null;default:0"`
	USDTTotal         int64               `gorm:"column:usdt_total;not null;default:0"`
	SmallUSDTTotal    int64               `gorm:"column:small_usdt_total;not null;default:0"`
	StakeTotal        int64               `gorm:"column:stake_total;not null;default:0"`
	DelegateTotal     int64               `gorm:"column:delegate_total;not null;default:0"`
	VoteTotal         int64               `gorm:"column:vote_total;not null;default:0"`
	MultiSigTotal     int64               `gorm:"column:multi_sig_total;not null;default:0"`
	TRXStats          types.TransferStats `gorm:"column:trx_stats;type:varchar(255);not null"`
	USDTStats         types.TransferStats `gorm:"column:usdt_stats;type:varchar(255);not null"`
}

func NewDailyTotalStatistic(date string, stat *UserStatistic) *DailyTotalStatistic {
	if stat == nil {
		return &DailyTotalStatistic{
			TxDate:    date,
			TRXStats:  types.NewTransferStats(),
			USDTStats: types.NewTransferStats(),
		}
	}
	trxStats := stat.TRXStats
	if v, _ := trxStats.Value(); v == "," {
		trxStats = types.NewTransferStats()
	}
	usdtStats := stat.USDTStats
	if v, _ := usdtStats.Value(); v == "," {
		usdtStats = types.NewTransferStats()
	}
	return &DailyTotalStatistic{
		TxDate:            date,
		Fee:               stat.Fee,
		EnergyTotal:       stat.EnergyTotal,
		EnergyFee:         stat.EnergyFee,
		EnergyUsage:       stat.EnergyUsage,
		EnergyOriginUsage: stat.EnergyOriginUsage,
		NetUsage:          stat.NetUsage,
		NetFee:            stat.NetFee,
		TxTotal:           stat.TxTotal,
		TRXTotal:          stat.TRXTotal,
		SmallTRXTotal:     stat.SmallTRXTotal,
		TRC10Total:        stat.TRC10Total,
		TRC20Total:        stat.TRC20Total,
		SCTotal:           stat.SCTotal,
		USDTTotal:         stat.USDTTotal,
		SmallUSDTTotal:    stat.SmallUSDTTotal,
		StakeTotal:        stat.StakeTotal,
		DelegateTotal:     stat.DelegateTotal,
		VoteTotal:         stat.VoteTotal,
		MultiSigTotal:     stat.MultiSigTotal,
		TRXStats:          trxStats,
		USDTStats:         usdtStats,
	}
}

func (d *DailyTotalStatistic) ToUserStatistic() *UserStatistic {
	if d == nil {
		return NewUserStatistic("")
	}
	return &UserStatistic{
		Fee:               d.Fee,
		EnergyTotal:       d.EnergyTotal,
		EnergyFee:         d.EnergyFee,
		EnergyUsage:       d.EnergyUsage,
		EnergyOriginUsage: d.EnergyOriginUsage,
		NetUsage:          d.NetUsage,
		NetFee:            d.NetFee,
		TxTotal:           d.TxTotal,
		TRXTotal:          d.TRXTotal,
		SmallTRXTotal:     d.SmallTRXTotal,
		TRC10Total:        d.TRC10Total,
		TRC20Total:        d.TRC20Total,
		SCTotal:           d.SCTotal,
		USDTTotal:         d.USDTTotal,
		SmallUSDTTotal:    d.SmallUSDTTotal,
		StakeTotal:        d.StakeTotal,
		DelegateTotal:     d.DelegateTotal,
		VoteTotal:         d.VoteTotal,
		MultiSigTotal:     d.MultiSigTotal,
		TRXStats:          d.TRXStats,
		USDTStats:         d.USDTStats,
	}
}
