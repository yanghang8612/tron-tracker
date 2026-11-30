//go:build integration

package database

import (
	"encoding/binary"
	"errors"
	"testing"

	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"tron-tracker/database/models"
)

func openChargerTestDB(t *testing.T, schemaName string) *gorm.DB {
	t.Helper()
	const base = "root:@tcp(127.0.0.1:3306)/"
	root, err := gorm.Open(mysql.Open(base+"?charset=utf8mb4&parseTime=True&loc=Local"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Skipf("no local mysql available: %v", err)
	}
	if err := root.Exec("DROP DATABASE IF EXISTS `" + schemaName + "`").Error; err != nil {
		t.Skipf("cannot reset test database: %v", err)
	}
	if err := root.Exec("CREATE DATABASE `" + schemaName + "`").Error; err != nil {
		t.Skipf("cannot create test database: %v", err)
	}
	t.Cleanup(func() { root.Exec("DROP DATABASE IF EXISTS `" + schemaName + "`") })

	db, err := gorm.Open(mysql.Open(base+schemaName+"?charset=utf8mb4&parseTime=True&loc=Local"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	return db
}

func TestChargerStoreCompactSchemaAndBackupLifecycle(t *testing.T) {
	db := openChargerTestDB(t, "charger_compact_itest")
	if err := db.Exec(CompactChargersTableSQL("chargers")).Error; err != nil {
		t.Fatalf("create compact chargers: %v", err)
	}
	if err := db.Exec(CompactChargerBackupsTableSQL("charger_backups")).Error; err != nil {
		t.Fatalf("create compact charger_backups: %v", err)
	}

	s := NewChargerStore(db, zap.NewNop().Sugar())
	s.Load()

	c := addrN(1)
	ex := addrN(100)
	bk := addrN(2)

	countMain := func() int64 {
		var n int64
		db.Model(&models.Charger{}).Count(&n)
		return n
	}
	countBackups := func() int64 {
		var n int64
		db.Model(&models.ChargerBackup{}).Count(&n)
		return n
	}

	// 1. Insert new charger -> 1 row in chargers, 0 in charger_backups
	s.ApplyCharge(c, ex, true, "Binance")
	s.FlushDirty()
	if countMain() != 1 || countBackups() != 0 {
		t.Fatalf("after first flush: main=%d backups=%d", countMain(), countBackups())
	}

	// 2. First unknown counterparty -> recorded in charger_backups
	s.ApplyCharge(c, bk, false, "")
	s.FlushDirty()
	if countMain() != 1 || countBackups() != 1 {
		t.Fatalf("after backup flush: main=%d backups=%d", countMain(), countBackups())
	}

	// 3. Failed second batch keeps remaining dirty keys retryable
	for i := range chargerWriteBatch + 7 {
		var payload [20]byte
		binary.BigEndian.PutUint32(payload[:], uint32(i))
		s.ApplyCharge(encodeAddr(payload), ex, true, "Binance")
	}
	injected := errors.New("simulated charger write failure")
	calls := 0
	const hook = "test:charger-compact-write"
	callback := db.Callback().Create()
	if err := callback.Before("gorm:create").Register(hook, func(tx *gorm.DB) {
		if tx.Statement.Table == "chargers" {
			calls++
			if calls == 2 {
				tx.AddError(injected)
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	err := s.doFlushLocked()
	callback.Remove(hook)
	if !errors.Is(err, injected) || countMain() != chargerWriteBatch+1 || s.DirtyLen() != 7 {
		t.Fatalf("failed batch: error=%v rows=%d pending=%d", err, countMain(), s.DirtyLen())
	}
	s.FlushDirty()
	if countMain() != chargerWriteBatch+8 || s.DirtyLen() != 0 {
		t.Fatalf("retry: rows=%d pending=%d", countMain(), s.DirtyLen())
	}

	// 4. Refresh clearing backup deletes the row from charger_backups
	bkKey, _ := decodeAddr(bk)
	if err := s.Refresh(func(n string) string { return n }, func(k [20]byte) (string, bool) {
		if k == bkKey {
			return "Binance", true
		}
		return "", false
	}); err != nil {
		t.Fatal(err)
	}
	if countBackups() != 0 {
		t.Fatalf("cleared backup row still present in charger_backups: %d", countBackups())
	}

	// 5. Re-set backup and verify reload restores both tables cleanly
	s.ApplyCharge(c, addrN(3), false, "")
	s.FlushDirty()
	reloaded := NewChargerStore(db, zap.NewNop().Sugar())
	reloaded.Load()
	if reloaded.Len() != chargerWriteBatch+8 {
		t.Fatalf("reloaded len=%d, want %d", reloaded.Len(), chargerWriteBatch+8)
	}
	if view, ok := reloaded.Get(c); !ok || view.ExchangeName != "Binance" || view.BackupAddress != addrN(3) || view.IsFake {
		t.Fatalf("reloaded view mismatch: %+v ok=%v", view, ok)
	}
}

func TestChargerStoreLegacySchemaCompat(t *testing.T) {
	db := openChargerTestDB(t, "charger_legacy_itest")
	if err := db.Exec(
		"CREATE TABLE `chargers` (" +
			"`id` bigint unsigned NOT NULL AUTO_INCREMENT," +
			"`address` varchar(34) DEFAULT NULL," +
			"`exchange_name` longtext," +
			"`backup_address` varchar(34) DEFAULT NULL," +
			"`is_fake` tinyint(1) DEFAULT NULL," +
			"PRIMARY KEY (`id`)," +
			"KEY `idx_chargers_address` (`address`)" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
	).Error; err != nil {
		t.Fatalf("create legacy chargers: %v", err)
	}

	s := NewChargerStore(db, zap.NewNop().Sugar())
	s.Load()
	if !s.legacySchema {
		t.Fatal("expected legacySchema=true")
	}

	c := addrN(1)
	ex := addrN(100)
	key, _ := decodeAddr(c)

	s.ApplyCharge(c, ex, true, "Binance")
	s.FlushDirty()

	var count int64
	db.Table("chargers").Count(&count)
	if count != 1 {
		t.Fatalf("legacy flush count=%d, want 1", count)
	}
	id := s.chargers[key].id
	if id == 0 {
		t.Fatal("legacy auto-increment id was not back-filled")
	}

	s.ApplyCharge(c, addrN(2), false, "")
	s.FlushDirty()
	db.Table("chargers").Count(&count)
	if count != 1 || s.chargers[key].id != id {
		t.Fatalf("legacy update failed: count=%d id=%d->%d", count, id, s.chargers[key].id)
	}

	// Duplicate row keeps the latest state on reload
	if err := db.Exec("INSERT INTO chargers(address, exchange_name, backup_address, is_fake) VALUES (?, 'Legacy', NULL, NULL), (NULL, NULL, NULL, NULL)", c).Error; err != nil {
		t.Fatal(err)
	}
	reloaded := NewChargerStore(db, zap.NewNop().Sugar())
	reloaded.Load()
	if reloaded.Len() != 1 || reloaded.skipped != 1 {
		t.Fatalf("reloaded len=%d skipped=%d", reloaded.Len(), reloaded.skipped)
	}
	if view, ok := reloaded.Get(c); !ok || view.ExchangeName != "Legacy" || view.BackupAddress != "" || view.IsFake {
		t.Fatalf("duplicate row mismatch: %+v ok=%v", view, ok)
	}
}
