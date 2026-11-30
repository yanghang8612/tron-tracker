package database

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"tron-tracker/database/models"
)

const (
	chargersStageTable        = "_compact_stage_chargers"
	chargerBackupsStageTable  = "_compact_stage_charger_backups"
	chargersOldTable          = "_compact_old_chargers"
	chargersDeltaTable        = "_compact_delta_chargers"
	chargersMetaTable         = "_compact_chargers_meta"
	chargersInsertTriggerName = "trg_compact_chargers_ai"
	chargersUpdateTriggerName = "trg_compact_chargers_au"
)

type ChargersCompactOptions struct {
	BatchSize uint64
	Sleep     time.Duration
	DropOld   bool
	Logger    *zap.SugaredLogger
}

func (o *ChargersCompactOptions) normalize() {
	if o.BatchSize == 0 {
		o.BatchSize = 100_000
	}
	if o.Logger == nil {
		o.Logger = zap.NewNop().Sugar()
	}
}

type chargersDeltaRow struct {
	Seq           uint64 `gorm:"column:seq"`
	Address       string `gorm:"column:address"`
	ExchangeName  string `gorm:"column:exchange_name"`
	BackupAddress string `gorm:"column:backup_address"`
	IsFake        bool   `gorm:"column:is_fake"`
}

// PrepareChargersCompaction performs zero-downtime staging of the ~47M-row
// chargers table into _compact_stage_chargers + _compact_stage_charger_backups
// while AFTER INSERT / AFTER UPDATE triggers capture live mutations into
// _compact_delta_chargers. Resumable across restarts.
func PrepareChargersCompaction(ctx context.Context, gdb *gorm.DB, opts ChargersCompactOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	opts.normalize()

	if !gdb.Migrator().HasTable("chargers") {
		return errors.New("chargers table does not exist")
	}
	isLegacy, err := tableHasColumn(ctx, gdb, "chargers", "backup_address")
	if err != nil {
		return err
	}
	if !isLegacy {
		opts.Logger.Info("chargers is already using the compact schema; nothing to prepare")
		return nil
	}

	if err := ensureChargersCompactScratchTables(gdb); err != nil {
		return err
	}
	if err := ensureChargersDeltaTriggers(ctx, gdb); err != nil {
		return err
	}

	highWaterID, hasHigh, err := getChargersCompactMeta(ctx, gdb, "high_water_id")
	if err != nil {
		return err
	}
	if !hasHigh {
		_, maxID, err := minMaxID(ctx, gdb, "chargers")
		if err != nil {
			return fmt.Errorf("read max chargers id: %w", err)
		}
		highWaterID = maxID
		if err := setChargersCompactMeta(gdb, "high_water_id", highWaterID); err != nil {
			return err
		}
		if err := setChargersCompactMeta(gdb, "last_copied_id", 0); err != nil {
			return err
		}
		if err := setChargersCompactMeta(gdb, "packed", 0); err != nil {
			return err
		}
	}

	lastCopied, _, err := getChargersCompactMeta(ctx, gdb, "last_copied_id")
	if err != nil {
		return err
	}
	opts.Logger.Infof("Starting chargers prepare: last_copied_id=%d high_water_id=%d batch=%d",
		lastCopied, highWaterID, opts.BatchSize)

	startedAt := time.Now()
	chunkNum := 0
	for lo := lastCopied + 1; lo <= highWaterID; {
		if err := ctx.Err(); err != nil {
			return err
		}
		hi := lo + opts.BatchSize - 1
		if hi < lo || hi > highWaterID {
			hi = highWaterID
		}

		if err := copyChargersBatch(ctx, gdb, lo, hi); err != nil {
			return err
		}
		if err := setChargersCompactMeta(gdb, "last_copied_id", hi); err != nil {
			return err
		}

		chunkNum++
		if chunkNum%10 == 0 || hi == highWaterID {
			pct := 100.0
			if highWaterID > 0 {
				pct = float64(hi) * 100.0 / float64(highWaterID)
			}
			opts.Logger.Infof("Chargers prepare progress: id=%d/%d (%.2f%%) elapsed=%s stage_mb=%.1f backup_mb=%.1f",
				hi, highWaterID, pct, time.Since(startedAt).Round(time.Second),
				tableSizeMB(ctx, gdb, chargersStageTable), tableSizeMB(ctx, gdb, chargerBackupsStageTable))
		}

		if hi == highWaterID {
			break
		}
		lo = hi + 1
		if err := sleepWithContext(ctx, opts.Sleep); err != nil {
			return err
		}
	}

	packed, _, err := getChargersCompactMeta(ctx, gdb, "packed")
	if err != nil {
		return err
	}
	if packed == 0 {
		opts.Logger.Info("Packing staged chargers B-trees via ALTER TABLE ENGINE=InnoDB...")
		if err := gdb.WithContext(ctx).Exec("ALTER TABLE `" + chargersStageTable + "` ENGINE=InnoDB").Error; err != nil {
			return fmt.Errorf("pack %s: %w", chargersStageTable, err)
		}
		if err := gdb.WithContext(ctx).Exec("ALTER TABLE `" + chargerBackupsStageTable + "` ENGINE=InnoDB").Error; err != nil {
			return fmt.Errorf("pack %s: %w", chargerBackupsStageTable, err)
		}
		if err := setChargersCompactMeta(gdb, "packed", 1); err != nil {
			return err
		}
	}

	replayed, err := replayChargersDelta(ctx, gdb)
	if err != nil {
		return err
	}
	opts.Logger.Infof("Chargers prepare ready for swap: delta_replayed=%d chargers_stage_mb=%.1f backups_stage_mb=%.1f",
		replayed, tableSizeMB(ctx, gdb, chargersStageTable), tableSizeMB(ctx, gdb, chargerBackupsStageTable))
	return nil
}

// SwapChargersCompaction drains remaining delta rows, drops capture triggers,
// and atomically swaps chargers + charger_backups into place. Callers should stop
// tracker.service briefly during Swap so zero in-flight writes occur between
// final delta drain and trigger drop.
func SwapChargersCompaction(ctx context.Context, gdb *gorm.DB, opts ChargersCompactOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	opts.normalize()

	if !gdb.Migrator().HasTable("chargers") {
		return errors.New("chargers table does not exist")
	}
	isLegacy, err := tableHasColumn(ctx, gdb, "chargers", "backup_address")
	if err != nil {
		return err
	}
	if !isLegacy {
		opts.Logger.Info("chargers is already using the compact schema; nothing to swap")
		return nil
	}
	if !gdb.Migrator().HasTable(chargersStageTable) || !gdb.Migrator().HasTable(chargerBackupsStageTable) {
		return errors.New("staged chargers tables missing; run -mode prepare first")
	}
	highWater, hasHigh, err := getChargersCompactMeta(ctx, gdb, "high_water_id")
	if err != nil || !hasHigh {
		return fmt.Errorf("missing high_water_id in %s (run -mode prepare first)", chargersMetaTable)
	}
	lastCopied, _, err := getChargersCompactMeta(ctx, gdb, "last_copied_id")
	if err != nil {
		return err
	}
	packed, _, err := getChargersCompactMeta(ctx, gdb, "packed")
	if err != nil {
		return err
	}
	if lastCopied < highWater || packed != 1 {
		return fmt.Errorf("prepare incomplete (last_copied=%d high_water=%d packed=%d)", lastCopied, highWater, packed)
	}

	if gdb.Migrator().HasTable("charger_backups") {
		var existingBackups int64
		if err := gdb.WithContext(ctx).Raw("SELECT COUNT(*) FROM `charger_backups`").Scan(&existingBackups).Error; err != nil {
			return err
		}
		if existingBackups > 0 {
			return fmt.Errorf("refusing swap: charger_backups already exists and is non-empty (%d rows)", existingBackups)
		}
		if err := gdb.WithContext(ctx).Exec("DROP TABLE `charger_backups`").Error; err != nil {
			return err
		}
	}

	replayed, err := replayChargersDelta(ctx, gdb)
	if err != nil {
		return err
	}
	if err := dropChargersDeltaTriggers(gdb); err != nil {
		return err
	}
	// Drain once more in case a write landed between initial drain and trigger drop.
	replayed2, err := replayChargersDelta(ctx, gdb)
	if err != nil {
		return err
	}

	var remainingDelta int64
	if err := gdb.WithContext(ctx).Raw("SELECT COUNT(*) FROM `" + chargersDeltaTable + "`").Scan(&remainingDelta).Error; err != nil {
		return err
	}
	if remainingDelta != 0 {
		return fmt.Errorf("refusing swap: %d delta rows still present after drain", remainingDelta)
	}

	if err := gdb.WithContext(ctx).Exec("DROP TABLE IF EXISTS `" + chargersOldTable + "`").Error; err != nil {
		return err
	}
	renameSQL := fmt.Sprintf("RENAME TABLE `chargers` TO `%s`, `%s` TO `chargers`, `%s` TO `charger_backups`",
		chargersOldTable, chargersStageTable, chargerBackupsStageTable)
	if err := gdb.WithContext(ctx).Exec(renameSQL).Error; err != nil {
		return fmt.Errorf("atomic chargers swap: %w", err)
	}

	if opts.DropOld {
		if err := gdb.WithContext(ctx).Exec("DROP TABLE IF EXISTS `" + chargersOldTable + "`").Error; err != nil {
			return fmt.Errorf("drop %s: %w", chargersOldTable, err)
		}
	}
	_ = gdb.WithContext(ctx).Exec("DROP TABLE IF EXISTS `" + chargersDeltaTable + "`, `" + chargersMetaTable + "`").Error

	opts.Logger.Infof("Chargers swap complete (replayed=%d+%d, dropOld=%v): chargers_mb=%.1f charger_backups_mb=%.1f",
		replayed, replayed2, opts.DropOld, tableSizeMB(ctx, gdb, "chargers"), tableSizeMB(ctx, gdb, "charger_backups"))
	return nil
}

// AbortChargersCompaction drops triggers and all staging/delta scratch tables
// without affecting the live legacy chargers table.
func AbortChargersCompaction(ctx context.Context, gdb *gorm.DB, opts ChargersCompactOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	opts.normalize()
	if err := dropChargersDeltaTriggers(gdb); err != nil {
		return err
	}
	if err := gdb.WithContext(ctx).Exec(fmt.Sprintf(
		"DROP TABLE IF EXISTS `%s`, `%s`, `%s`, `%s`",
		chargersStageTable, chargerBackupsStageTable, chargersDeltaTable, chargersMetaTable,
	)).Error; err != nil {
		return err
	}
	opts.Logger.Info("Aborted chargers compaction and removed triggers/scratch tables")
	return nil
}

// LogChargersCompactionStatus logs current schema and staging progress.
func LogChargersCompactionStatus(ctx context.Context, gdb *gorm.DB, opts ChargersCompactOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	opts.normalize()
	isLegacy, err := tableHasColumn(ctx, gdb, "chargers", "backup_address")
	if err != nil {
		return err
	}
	var triggerCount int64
	_ = gdb.WithContext(ctx).Raw(
		"SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema = DATABASE() AND trigger_name IN (?, ?)",
		chargersInsertTriggerName, chargersUpdateTriggerName,
	).Scan(&triggerCount).Error

	var high, copied, packed, deltaCnt int64
	if gdb.Migrator().HasTable(chargersMetaTable) {
		h, _, _ := getChargersCompactMeta(ctx, gdb, "high_water_id")
		c, _, _ := getChargersCompactMeta(ctx, gdb, "last_copied_id")
		p, _, _ := getChargersCompactMeta(ctx, gdb, "packed")
		high, copied, packed = int64(h), int64(c), int64(p)
	}
	if gdb.Migrator().HasTable(chargersDeltaTable) {
		_ = gdb.WithContext(ctx).Raw("SELECT COUNT(*) FROM `" + chargersDeltaTable + "`").Scan(&deltaCnt).Error
	}
	opts.Logger.Infof("Chargers status: legacy=%v chargers_mb=%.1f triggers=%d copied=%d/%d packed=%d delta=%d stage_mb=%.1f backup_stage_mb=%.1f",
		isLegacy, tableSizeMB(ctx, gdb, "chargers"), triggerCount, copied, high, packed, deltaCnt,
		tableSizeMB(ctx, gdb, chargersStageTable), tableSizeMB(ctx, gdb, chargerBackupsStageTable))
	return nil
}

func ensureChargersCompactScratchTables(gdb *gorm.DB) error {
	for _, ddl := range []string{
		strings.Replace(CompactChargersTableSQL(chargersStageTable), "CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1),
		strings.Replace(CompactChargerBackupsTableSQL(chargerBackupsStageTable), "CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s` (\n"+
			"  `seq` bigint unsigned NOT NULL AUTO_INCREMENT,\n"+
			"  `address` varchar(34) NOT NULL,\n"+
			"  `exchange_name` varchar(128) NOT NULL,\n"+
			"  `backup_address` varchar(128) NOT NULL,\n"+
			"  `is_fake` tinyint(1) NOT NULL,\n"+
			"  PRIMARY KEY (`seq`)\n"+
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci", chargersDeltaTable),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s` (\n"+
			"  `k` varchar(32) NOT NULL,\n"+
			"  `v` bigint unsigned NOT NULL,\n"+
			"  PRIMARY KEY (`k`)\n"+
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci", chargersMetaTable),
	} {
		if err := gdb.Exec(ddl).Error; err != nil {
			return fmt.Errorf("ensure chargers scratch table: %w", err)
		}
	}
	return nil
}

func ensureChargersDeltaTriggers(ctx context.Context, gdb *gorm.DB) error {
	specs := []struct {
		name  string
		event string
	}{
		{chargersInsertTriggerName, "AFTER INSERT"},
		{chargersUpdateTriggerName, "AFTER UPDATE"},
	}
	for _, spec := range specs {
		var exists int64
		if err := gdb.WithContext(ctx).Raw(
			"SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema = DATABASE() AND trigger_name = ?",
			spec.name,
		).Scan(&exists).Error; err != nil {
			return err
		}
		if exists > 0 {
			continue
		}
		ddl := fmt.Sprintf(
			"CREATE TRIGGER `%s` %s ON `chargers` FOR EACH ROW "+
				"BEGIN "+
				"IF NEW.`address` IS NOT NULL AND NEW.`address` <> '' THEN "+
				"INSERT INTO `%s` (`address`,`exchange_name`,`backup_address`,`is_fake`) "+
				"VALUES (NEW.`address`, COALESCE(NEW.`exchange_name`, ''), COALESCE(NEW.`backup_address`, ''), COALESCE(NEW.`is_fake`, 0)); "+
				"END IF; "+
				"END",
			spec.name, spec.event, chargersDeltaTable,
		)
		if err := gdb.WithContext(ctx).Exec(ddl).Error; err != nil {
			return fmt.Errorf("create trigger %s: %w", spec.name, err)
		}
	}
	return nil
}

func dropChargersDeltaTriggers(gdb *gorm.DB) error {
	for _, name := range []string{chargersInsertTriggerName, chargersUpdateTriggerName} {
		if err := gdb.Exec("DROP TRIGGER IF EXISTS `" + name + "`").Error; err != nil {
			return fmt.Errorf("drop trigger %s: %w", name, err)
		}
	}
	return nil
}

func getChargersCompactMeta(ctx context.Context, gdb *gorm.DB, key string) (uint64, bool, error) {
	type metaRow struct {
		Val uint64 `gorm:"column:v"`
	}
	var rows []metaRow
	if err := gdb.WithContext(ctx).Raw("SELECT `v` FROM `"+chargersMetaTable+"` WHERE `k` = ?", key).Scan(&rows).Error; err != nil {
		return 0, false, err
	}
	if len(rows) == 0 {
		return 0, false, nil
	}
	return rows[0].Val, true, nil
}

func setChargersCompactMeta(gdb *gorm.DB, key string, val uint64) error {
	return gdb.Exec(
		"INSERT INTO `"+chargersMetaTable+"` (`k`, `v`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `v` = VALUES(`v`)",
		key, val,
	).Error
}

func copyChargersBatch(ctx context.Context, gdb *gorm.DB, lo, hi uint64) error {
	mainSQL := fmt.Sprintf(
		"INSERT INTO `%s` (`address`,`exchange_name`,`is_fake`) "+
			"SELECT `address`, COALESCE(`exchange_name`,''), COALESCE(`is_fake`,0) "+
			"FROM `chargers` WHERE `id` BETWEEN %d AND %d AND `address` IS NOT NULL AND `address` <> '' "+
			"ORDER BY `id` "+
			"ON DUPLICATE KEY UPDATE `exchange_name`=VALUES(`exchange_name`), `is_fake`=VALUES(`is_fake`)",
		chargersStageTable, lo, hi,
	)
	if err := gdb.WithContext(ctx).Exec(mainSQL).Error; err != nil {
		return fmt.Errorf("copy chargers [%d..%d]: %w", lo, hi, err)
	}

	bkSQL := fmt.Sprintf(
		"INSERT INTO `%s` (`address`,`backup_address`) "+
			"SELECT `address`, `backup_address` "+
			"FROM `chargers` WHERE `id` BETWEEN %d AND %d AND `address` IS NOT NULL AND `address` <> '' "+
			"AND `backup_address` IS NOT NULL AND `backup_address` <> '' "+
			"ORDER BY `id` "+
			"ON DUPLICATE KEY UPDATE `backup_address`=VALUES(`backup_address`)",
		chargerBackupsStageTable, lo, hi,
	)
	if err := gdb.WithContext(ctx).Exec(bkSQL).Error; err != nil {
		return fmt.Errorf("copy charger backups [%d..%d]: %w", lo, hi, err)
	}

	// If a later duplicate row for an existing backup address cleared backup_address,
	// ensure the stale backup is removed unless an even later row in [lo..hi] re-set one.
	type emptyCandidate struct {
		Address string `gorm:"column:address"`
		EmptyID uint64 `gorm:"column:empty_id"`
	}
	var hits []emptyCandidate
	probeSQL := fmt.Sprintf(
		"SELECT c.`address`, MAX(c.`id`) AS empty_id "+
			"FROM `chargers` c INNER JOIN `%s` b ON b.`address` = c.`address` "+
			"WHERE c.`id` BETWEEN %d AND %d AND (c.`backup_address` IS NULL OR c.`backup_address` = '') "+
			"GROUP BY c.`address`",
		chargerBackupsStageTable, lo, hi,
	)
	if err := gdb.WithContext(ctx).Raw(probeSQL).Scan(&hits).Error; err != nil {
		return fmt.Errorf("probe cleared backups [%d..%d]: %w", lo, hi, err)
	}
	for _, h := range hits {
		var latestNonEmpty uint64
		if err := gdb.WithContext(ctx).Raw(
			"SELECT COALESCE(MAX(`id`), 0) FROM `chargers` WHERE `address` = ? AND `id` BETWEEN ? AND ? AND `backup_address` IS NOT NULL AND `backup_address` <> ''",
			h.Address, lo, hi,
		).Scan(&latestNonEmpty).Error; err != nil {
			return err
		}
		if h.EmptyID > latestNonEmpty {
			if err := gdb.WithContext(ctx).Exec("DELETE FROM `"+chargerBackupsStageTable+"` WHERE `address` = ?", h.Address).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

func replayChargersDelta(ctx context.Context, gdb *gorm.DB) (int64, error) {
	const batchLimit = 5000
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		var rows []chargersDeltaRow
		if err := gdb.WithContext(ctx).Raw(
			fmt.Sprintf("SELECT `seq`,`address`,`exchange_name`,`backup_address`,`is_fake` FROM `%s` ORDER BY `seq` ASC LIMIT %d",
				chargersDeltaTable, batchLimit),
		).Scan(&rows).Error; err != nil {
			return total, fmt.Errorf("read %s: %w", chargersDeltaTable, err)
		}
		if len(rows) == 0 {
			return total, nil
		}

		maxSeq := rows[len(rows)-1].Seq
		order := make([]string, 0, len(rows))
		latest := make(map[string]chargersDeltaRow, len(rows))
		for _, r := range rows {
			if r.Address == "" {
				continue
			}
			if _, ok := latest[r.Address]; !ok {
				order = append(order, r.Address)
			}
			latest[r.Address] = r
		}

		mainRows := make([]models.Charger, 0, len(order))
		upsertBackups := make([]models.ChargerBackup, 0)
		clearBackups := make([]string, 0)
		for _, addr := range order {
			r := latest[addr]
			mainRows = append(mainRows, models.Charger{
				Address:      r.Address,
				ExchangeName: r.ExchangeName,
				IsFake:       r.IsFake,
			})
			if r.BackupAddress != "" {
				upsertBackups = append(upsertBackups, models.ChargerBackup{
					Address:       r.Address,
					BackupAddress: r.BackupAddress,
				})
			} else {
				clearBackups = append(clearBackups, r.Address)
			}
		}

		if err := gdb.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			const writeChunk = 500
			for i := 0; i < len(mainRows); i += writeChunk {
				chunk := mainRows[i:min(i+writeChunk, len(mainRows))]
				if err := tx.Table(chargersStageTable).Clauses(clause.OnConflict{
					Columns:   []clause.Column{{Name: "address"}},
					DoUpdates: clause.AssignmentColumns([]string{"exchange_name", "is_fake"}),
				}).Create(&chunk).Error; err != nil {
					return err
				}
			}
			for i := 0; i < len(upsertBackups); i += writeChunk {
				chunk := upsertBackups[i:min(i+writeChunk, len(upsertBackups))]
				if err := tx.Table(chargerBackupsStageTable).Clauses(clause.OnConflict{
					Columns:   []clause.Column{{Name: "address"}},
					DoUpdates: clause.AssignmentColumns([]string{"backup_address"}),
				}).Create(&chunk).Error; err != nil {
					return err
				}
			}
			for i := 0; i < len(clearBackups); i += writeChunk {
				chunk := clearBackups[i:min(i+writeChunk, len(clearBackups))]
				if err := tx.Exec("DELETE FROM `"+chargerBackupsStageTable+"` WHERE `address` IN ?", chunk).Error; err != nil {
					return err
				}
			}
			return tx.Exec("DELETE FROM `"+chargersDeltaTable+"` WHERE `seq` <= ?", maxSeq).Error
		}); err != nil {
			return total, fmt.Errorf("replay chargers delta <= %d: %w", maxSeq, err)
		}
		total += int64(len(rows))
	}
}
