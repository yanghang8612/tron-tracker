package models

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
	Exchange        string `gorm:"column:exchange;size:64;primaryKey;autoIncrement:false"`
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
