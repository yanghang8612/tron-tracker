package models

import "time"

// TxArchiveDay records a finalized daily transactions_YYMMDD table that has
// been verified and archived into a ZSTD-compressed Parquet file.
type TxArchiveDay struct {
	TxDate        string    `gorm:"type:varchar(6);primaryKey"`
	ParquetPath   string    `gorm:"type:varchar(255);not null"`
	RowCount      int64     `gorm:"not null"`
	MinID         uint64    `gorm:"not null"`
	MaxID         uint64    `gorm:"not null"`
	MinHeight     uint64    `gorm:"not null"`
	MaxHeight     uint64    `gorm:"not null"`
	FeeSum        int64     `gorm:"not null"`
	FileSizeBytes int64     `gorm:"not null"`
	ArchivedAt    time.Time `gorm:"not null"`
}

func (TxArchiveDay) TableName() string { return "tx_archive_days" }
