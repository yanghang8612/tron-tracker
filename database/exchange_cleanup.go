package database

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"

	"tron-tracker/common"
	"tron-tracker/database/models"
)

const (
	defaultExchangeCleanupBatchSize = 5000
	maxExchangeCleanupBatchSize     = 20000
)

type ExchangeCleanupOptions struct {
	DryRun    bool
	BatchSize int
	Sleep     time.Duration
	Logger    *zap.SugaredLogger
}

type EmptyExchangeEntry struct {
	ID         uint
	Address    string
	Name       string
	OriginName string
}

type ExchangeRenameSummary struct {
	OldName string
	NewName string
	Count   int
}

type UnfakeExchangeSummary struct {
	Exchange string
	Count    int
}

type UnfakePairSummary struct {
	OldExchange   string
	BackupName    string
	Target        string
	Count         int
}

type ExchangeCleanupReport struct {
	DryRun              bool
	TotalExchanges      int
	EmptyExchanges      []EmptyExchangeEntry
	RenamedExchanges    []ExchangeRenameSummary
	ScannedBackups      int
	SkippedAddrBackups  int
	SkippedRealConflict int
	SkippedExchangeAddr int
	UnfakedTotal        int
	UnfakedByExchange   []UnfakeExchangeSummary
	UnfakedByPair       []UnfakePairSummary
}

// resolveFalsePositiveUnfake decides whether a fake charger backed by a
// non-address conflict name is a confirmed false positive caused by
// same-exchange naming drift or empty-name poisoning.
//
// It returns (targetCanonicalName, true) ONLY when:
//  1. backupName is NOT a valid TRON address (i.e. it is a confBackup, never an addrBackup), AND
//  2. Either:
//     a. common.IsSameExchange(curName, backupName) is true (same exchange, e.g. MXC <-> MEXC,
//        Kraken <-> Kraken:, KuCoin <-> Kucoin, West <-> WestWallet, AnWin <-> AnWin Withdrawal), OR
//     b. Exactly one side is empty after trimming (empty-name exchange poisoning, e.g. "" <-> Cobo Custody), AND
//  3. The resolved canonical exchange name exists in the active canonical exchange registry.
func resolveFalsePositiveUnfake(curName, backupName string, canonical map[string]string) (string, bool) {
	if _, isAddr := decodeAddr(backupName); isAddr {
		return "", false
	}
	curTrim := common.TrimExchangeName(curName)
	bkTrim := common.TrimExchangeName(backupName)

	var candidate string
	switch {
	case curTrim != "" && bkTrim != "" && common.IsSameExchange(curTrim, bkTrim):
		candidate = bkTrim
	case curTrim == "" && bkTrim != "":
		candidate = bkTrim
	case bkTrim == "" && curTrim != "":
		candidate = curTrim
	default:
		return "", false
	}

	canon, ok := canonical[strings.ToLower(candidate)]
	if !ok || canon == "" {
		return "", false
	}
	return canon, true
}

// RunExchangeCleanup performs a safe, idempotent cleanup of:
//  1. Empty-name rows in `exchanges` (deleted when !opts.DryRun),
//  2. Split/unnormalized `exchanges.name` rows (updated to canonical names), and
//  3. Confirmed false-positive `is_fake=1` rows in `chargers` backed by `charger_backups`
//     (same-exchange alias/casing/punctuation conflicts and empty-name poisoning).
//
// IMPORTANT: Run `--apply` while tracker.service is stopped (then restart it) so
// in-memory ChargerStore state reloads cleanly from MySQL.
func RunExchangeCleanup(ctx context.Context, gdb *gorm.DB, opts ExchangeCleanupOptions) (*ExchangeCleanupReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if gdb == nil {
		return nil, fmt.Errorf("exchange cleanup: nil db")
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = defaultExchangeCleanupBatchSize
	}
	if batchSize > maxExchangeCleanupBatchSize {
		batchSize = maxExchangeCleanupBatchSize
	}
	log := opts.Logger
	if log == nil {
		log = zap.NewNop().Sugar()
	}

	report := &ExchangeCleanupReport{DryRun: opts.DryRun}

	// Phase 1: Inspect and normalize exchanges table.
	var exchanges []models.Exchange
	if err := gdb.WithContext(ctx).Order("id ASC").Find(&exchanges).Error; err != nil {
		return nil, fmt.Errorf("load exchanges: %w", err)
	}
	report.TotalExchanges = len(exchanges)

	type validRow struct {
		row     models.Exchange
		trimmed string
	}
	validRows := make([]validRow, 0, len(exchanges))
	canonical := make(map[string]string, len(exchanges))
	validExchangeAddrs := make(map[string]struct{}, len(exchanges))
	emptyIDs := make([]uint, 0)

	for _, ex := range exchanges {
		raw := strings.TrimSpace(ex.OriginName)
		if raw == "" {
			raw = strings.TrimSpace(ex.Name)
		}
		trimmed := common.TrimExchangeName(raw)
		if trimmed == "" {
			report.EmptyExchanges = append(report.EmptyExchanges, EmptyExchangeEntry{
				ID:         ex.ID,
				Address:    ex.Address,
				Name:       ex.Name,
				OriginName: ex.OriginName,
			})
			emptyIDs = append(emptyIDs, ex.ID)
			validExchangeAddrs[ex.Address] = struct{}{}
			continue
		}
		validRows = append(validRows, validRow{row: ex, trimmed: trimmed})
		validExchangeAddrs[ex.Address] = struct{}{}
		low := strings.ToLower(trimmed)
		if preferCanonicalExchangeName(trimmed, canonical[low]) {
			canonical[low] = trimmed
		}
	}

	type renameKey struct{ oldName, newName string }
	renameCounts := make(map[renameKey]int)
	renamesByTarget := make(map[string][]uint)
	for _, vr := range validRows {
		target := canonical[strings.ToLower(vr.trimmed)]
		if vr.row.Name != target {
			renameCounts[renameKey{oldName: vr.row.Name, newName: target}]++
			renamesByTarget[target] = append(renamesByTarget[target], vr.row.ID)
		}
	}
	for k, cnt := range renameCounts {
		report.RenamedExchanges = append(report.RenamedExchanges, ExchangeRenameSummary{
			OldName: k.oldName,
			NewName: k.newName,
			Count:   cnt,
		})
	}
	sort.Slice(report.RenamedExchanges, func(i, j int) bool {
		if report.RenamedExchanges[i].NewName != report.RenamedExchanges[j].NewName {
			return report.RenamedExchanges[i].NewName < report.RenamedExchanges[j].NewName
		}
		return report.RenamedExchanges[i].OldName < report.RenamedExchanges[j].OldName
	})

	if !opts.DryRun && (len(emptyIDs) > 0 || len(renamesByTarget) > 0) {
		if err := gdb.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if len(emptyIDs) > 0 {
				if err := tx.Where("id IN ?", emptyIDs).Delete(&models.Exchange{}).Error; err != nil {
					return fmt.Errorf("delete empty exchanges: %w", err)
				}
			}
			targets := make([]string, 0, len(renamesByTarget))
			for target := range renamesByTarget {
				targets = append(targets, target)
			}
			sort.Strings(targets)
			for _, target := range targets {
				ids := renamesByTarget[target]
				if err := tx.Model(&models.Exchange{}).Where("id IN ?", ids).Update("name", target).Error; err != nil {
					return fmt.Errorf("rename exchanges to %q: %w", target, err)
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	log.Infof("Phase 1 exchanges (dry_run=%t): total=%d empty_removed=%d rename_groups=%d",
		opts.DryRun, report.TotalExchanges, len(report.EmptyExchanges), len(report.RenamedExchanges))

	// Phase 2: Targeted unfake over compact charger_backups + chargers.
	if !gdb.Migrator().HasTable("charger_backups") || !gdb.Migrator().HasTable("chargers") {
		return report, nil
	}

	type backupJoinRow struct {
		Address       string `gorm:"column:address"`
		BackupAddress string `gorm:"column:backup_address"`
		ExchangeName  string `gorm:"column:exchange_name"`
		IsFake        bool   `gorm:"column:is_fake"`
	}
	type pairKey struct{ oldEx, bk, target string }

	unfakeByEx := make(map[string]int)
	unfakeByPair := make(map[pairKey]int)
	lastAddr := ""

	for {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		var rows []backupJoinRow
		err := gdb.WithContext(ctx).Raw(`
			SELECT b.address,
			       COALESCE(b.backup_address, '') AS backup_address,
			       COALESCE(c.exchange_name, '') AS exchange_name,
			       COALESCE(c.is_fake, 0) AS is_fake
			FROM charger_backups b
			STRAIGHT_JOIN chargers c ON c.address = b.address
			WHERE b.address > ?
			ORDER BY b.address ASC
			LIMIT ?`, lastAddr, batchSize).Scan(&rows).Error
		if err != nil {
			return report, fmt.Errorf("scan charger_backups after %q: %w", lastAddr, err)
		}
		if len(rows) == 0 {
			break
		}
		lastAddr = rows[len(rows)-1].Address
		report.ScannedBackups += len(rows)

		byTarget := make(map[string][]string)
		clearAddrs := make([]string, 0)

		for _, r := range rows {
			if _, isAddr := decodeAddr(r.BackupAddress); isAddr {
				report.SkippedAddrBackups++
				continue
			}
			if !r.IsFake {
				continue
			}
			if _, isExAddr := validExchangeAddrs[r.Address]; isExAddr {
				report.SkippedExchangeAddr++
				continue
			}
			target, ok := resolveFalsePositiveUnfake(r.ExchangeName, r.BackupAddress, canonical)
			if !ok {
				report.SkippedRealConflict++
				continue
			}
			byTarget[target] = append(byTarget[target], r.Address)
			clearAddrs = append(clearAddrs, r.Address)
			report.UnfakedTotal++
			unfakeByEx[target]++
			unfakeByPair[pairKey{oldEx: r.ExchangeName, bk: r.BackupAddress, target: target}]++
		}

		if !opts.DryRun && len(clearAddrs) > 0 {
			if err := gdb.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				targets := make([]string, 0, len(byTarget))
				for target := range byTarget {
					targets = append(targets, target)
				}
				sort.Strings(targets)
				for _, target := range targets {
					addrs := byTarget[target]
					if err := tx.Exec(
						"UPDATE chargers SET is_fake = 0, exchange_name = ? WHERE address IN ? AND is_fake = 1",
						target, addrs,
					).Error; err != nil {
						return fmt.Errorf("unfake %d chargers for %q: %w", len(addrs), target, err)
					}
				}
				if err := tx.Where("address IN ?", clearAddrs).Delete(&models.ChargerBackup{}).Error; err != nil {
					return fmt.Errorf("delete %d charger_backups: %w", len(clearAddrs), err)
				}
				return nil
			}); err != nil {
				return report, err
			}
			if opts.Sleep > 0 {
				select {
				case <-ctx.Done():
					return report, ctx.Err()
				case <-time.After(opts.Sleep):
				}
			}
		}

		if report.ScannedBackups%(batchSize*20) == 0 {
			log.Infof("Progress (dry_run=%t): scanned_backups=%d unfaked=%d skipped_addr=%d skipped_real_conflict=%d",
				opts.DryRun, report.ScannedBackups, report.UnfakedTotal, report.SkippedAddrBackups, report.SkippedRealConflict)
		}
		if len(rows) < batchSize {
			break
		}
	}

	for ex, cnt := range unfakeByEx {
		report.UnfakedByExchange = append(report.UnfakedByExchange, UnfakeExchangeSummary{Exchange: ex, Count: cnt})
	}
	sort.Slice(report.UnfakedByExchange, func(i, j int) bool {
		if report.UnfakedByExchange[i].Count != report.UnfakedByExchange[j].Count {
			return report.UnfakedByExchange[i].Count > report.UnfakedByExchange[j].Count
		}
		return report.UnfakedByExchange[i].Exchange < report.UnfakedByExchange[j].Exchange
	})

	for p, cnt := range unfakeByPair {
		report.UnfakedByPair = append(report.UnfakedByPair, UnfakePairSummary{
			OldExchange: p.oldEx,
			BackupName:  p.bk,
			Target:      p.target,
			Count:       cnt,
		})
	}
	sort.Slice(report.UnfakedByPair, func(i, j int) bool {
		if report.UnfakedByPair[i].Count != report.UnfakedByPair[j].Count {
			return report.UnfakedByPair[i].Count > report.UnfakedByPair[j].Count
		}
		return report.UnfakedByPair[i].Target < report.UnfakedByPair[j].Target
	})

	log.Infof("Phase 2 unfake done (dry_run=%t): scanned=%d unfaked=%d skipped_addr=%d skipped_real_conflict=%d skipped_exchange_addr=%d",
		opts.DryRun, report.ScannedBackups, report.UnfakedTotal, report.SkippedAddrBackups, report.SkippedRealConflict, report.SkippedExchangeAddr)
	return report, nil
}
