package models

type Charger struct {
	ID            uint   `gorm:"-" json:"-"`
	Address       string `gorm:"column:address;size:34;primaryKey"`
	ExchangeName  string `gorm:"column:exchange_name;size:128;not null;default:''"`
	BackupAddress string `gorm:"-" json:"-"`
	IsFake        bool   `gorm:"column:is_fake;not null;default:0"`
}

// ChargerBackup stores the sparse (~3.9%) non-empty backup_address values
// (counterparty address or conflicting exchange name) outside the 47M-row chargers table.
type ChargerBackup struct {
	Address       string `gorm:"column:address;size:34;primaryKey"`
	BackupAddress string `gorm:"column:backup_address;size:128;not null"`
}

func (ChargerBackup) TableName() string {
	return "charger_backups"
}
