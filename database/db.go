package database

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"tron-tracker/common"
	"tron-tracker/config"
	"tron-tracker/database/models"
	"tron-tracker/net"
	"tron-tracker/tron/types"

	"github.com/dustin/go-humanize"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const USDT = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"

type RawDB struct {
	db                 *gorm.DB
	cfg                config.DBConfig
	exchangeMu         sync.RWMutex
	exchanges          map[string]*models.Exchange
	exchangesUpdatedAt time.Time
	exchangesRetryAt   time.Time
	exchangesFailures  uint
	validTokens        map[string]string // address -> token name

	lastTrackedBlockNum  uint
	lastTrackedBlockTime int64
	isTableMigrated      map[string]bool
	tableLock            sync.Mutex
	statsLock            sync.Mutex
	exchangeStatsMu      sync.Mutex
	trackingDateMu       sync.RWMutex
	chargerStore         *ChargerStore

	trackingDate string
	flushedDate  string
	countedDate  string
	countedWeek  string
	statsCh      chan string

	loopWG sync.WaitGroup
	quitCh chan struct{}

	logger *zap.SugaredLogger
}

// resumeBlockNum decides where to resume tracking for trackingDate. If
// transactions_<trackingDate> exists and is non-empty, returns MAX(height) and
// resumed=true (caller resumes at MAX+1, keeps the table). Otherwise returns
// fallbackStartNum-1 and resumed=false (caller drops + starts the day fresh).
func resumeBlockNum(gdb *gorm.DB, trackingDate string, fallbackStartNum int) (lastNum uint, resumed bool) {
	// fallbackStartNum is the configured/persisted day-start block (always >= 1 in
	// practice), so fallbackStartNum-1 is a valid pre-day-start resume cursor.
	table := "transactions_" + trackingDate
	if !gdb.Migrator().HasTable(table) {
		return uint(fallbackStartNum - 1), false
	}
	var maxHeight uint
	// Fail loud on a query error: silently treating it as "empty" (maxHeight==0)
	// would make the caller drop the day's table and re-sync the whole day from the
	// network — the exact behavior this change removes. New() panics on DB errors
	// throughout, so stay consistent.
	if err := gdb.Table(table).Select("COALESCE(MAX(height), 0)").Scan(&maxHeight).Error; err != nil {
		panic(fmt.Sprintf("resumeBlockNum: query MAX(height) of %s: %v", table, err))
	}
	if maxHeight == 0 {
		return uint(fallbackStartNum - 1), false
	}
	return maxHeight, true
}

func New(cfg *config.DBConfig) *RawDB {
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.User, cfg.Password, cfg.Host, cfg.DB)
	db, dbErr := gorm.Open(mysql.Open(dsn), &gorm.Config{
		SkipDefaultTransaction: true,
		Logger:                 logger.Discard,
	})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.ExchangeStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.FeeStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.FungibleTokenStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.Meta{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.PhishingStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.Rule{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.USDTSupplyStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.USDTStorageStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.HoldingsStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.ExchangeResourceStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	dbErr = db.AutoMigrate(&models.TransferFeeStatistic{})
	if dbErr != nil {
		panic(dbErr)
	}

	// Compact read model for resource ranking endpoints. Finalized days are
	// populated automatically by flushDailyStats; cmd/resource-backfill handles
	// historical ranges. The completion table keeps reads on canonical daily
	// tables until each date is safely projected.
	dbErr = db.AutoMigrate(&models.ResourceTransaction{}, &models.ResourceTransactionDay{})
	if dbErr != nil {
		panic(dbErr)
	}

	// Compact daily summary read models for /daily_stats, /top_addrs, and
	// /top_users. Populated automatically by flushDailyStats; cmd/summary-backfill
	// handles historical ranges. Reads fall back to canonical tables until a
	// date is marked complete in daily_summary_days.
	dbErr = db.AutoMigrate(
		&models.DailySummaryDay{},
		&models.DailyCollectEnergyProvider{},
		&models.DailyTokenAmountBucket{},
		&models.DailyTypeFeeStat{},
		&models.DailyAddrActivityStat{},
		&models.DailyNetworkTotal{},
		&models.DailyAddressTopN{},
		&models.DailyTotalStatistic{},
		&models.TxArchiveDay{},
	)
	if dbErr != nil {
		panic(dbErr)
	}

	var trackingDateMeta models.Meta
	db.Where(models.Meta{Key: models.TrackingDateKey}).Attrs(models.Meta{Val: cfg.StartDate}).FirstOrCreate(&trackingDateMeta)

	var countedDateMeta models.Meta
	db.Where(models.Meta{Key: models.CountedDateKey}).Attrs(models.Meta{Val: cfg.StartDate}).FirstOrCreate(&countedDateMeta)

	var countedWeekMeta models.Meta
	db.Where(models.Meta{Key: models.CountedWeekKey}).Attrs(models.Meta{Val: cfg.StartDate}).FirstOrCreate(&countedWeekMeta)

	db.Migrator().DropTable("transfers_" + trackingDateMeta.Val)

	var trackingStartBlockNumMeta models.Meta
	db.Where(models.Meta{Key: models.TrackingStartBlockNumKey}).Attrs(models.Meta{Val: strconv.Itoa(cfg.StartNum)}).FirstOrCreate(&trackingStartBlockNumMeta)
	trackingStartBlockNum, _ := strconv.Atoi(trackingStartBlockNumMeta.Val)

	lastNum, resumed := resumeBlockNum(db, trackingDateMeta.Val, trackingStartBlockNum)
	if !resumed {
		db.Migrator().DropTable("transactions_" + trackingDateMeta.Val)
	}

	var volumeReminders models.Meta
	db.Where(models.Meta{Key: models.VolumeReminders}).Attrs(models.Meta{Val: ""}).FirstOrCreate(&volumeReminders)

	defaultFlushed := ""
	if td, err := time.Parse("060102", trackingDateMeta.Val); err == nil {
		defaultFlushed = td.AddDate(0, 0, -1).Format("060102")
	}
	var flushedDateMeta models.Meta
	db.Where(models.Meta{Key: models.FlushedDateKey}).Attrs(models.Meta{Val: defaultFlushed}).FirstOrCreate(&flushedDateMeta)

	validTokens := make(map[string]string)
	for _, token := range cfg.ValidTokens {
		validTokens[token[0]] = token[1]
	}
	// TRX token symbol is "TRX"
	validTokens["TRX"] = "TRX"

	rawDB := &RawDB{
		db:          db,
		cfg:         *cfg,
		exchanges:   make(map[string]*models.Exchange),
		validTokens: validTokens,

		lastTrackedBlockNum: lastNum,
		isTableMigrated:     make(map[string]bool),

		trackingDate: trackingDateMeta.Val,
		flushedDate:  flushedDateMeta.Val,
		countedDate:  countedDateMeta.Val,
		countedWeek:  countedWeekMeta.Val,
		statsCh:      make(chan string),

		quitCh: make(chan struct{}),
		logger: zap.S().Named("[db]"),
	}

	rawDB.loadExchanges()
	rawDB.reconcileCountedWeek()
	rawDB.chargerStore = NewChargerStore(db, rawDB.logger)
	rawDB.chargerStore.Load()

	return rawDB
}

// RefreshChargers flushes dirty chargers, normalizes exchange names, and
// reconciles backup addresses against the latest exchange metadata.
func (db *RawDB) RefreshChargers() error {
	return db.refreshChargers()
}

func (db *RawDB) refreshChargers() error {
	db.logger.Info("Start refreshing chargers")
	db.exchangeMu.Lock()
	defer db.exchangeMu.Unlock()

	exchanges := make(map[[20]byte]*models.Exchange, len(db.exchanges))
	for addr, exchange := range db.exchanges {
		if exchange == nil || strings.TrimSpace(exchange.Name) == "" {
			continue
		}
		if key, ok := decodeAddr(addr); ok {
			exchanges[key] = exchange
		}
	}
	// Use exchange pointers under the metadata lock so a canonical case
	// change also updates the name seen by the backup-address check.
	err := db.chargerStore.Refresh(db.resolveExchangeName, func(key [20]byte) (string, bool) {
		if exchange := exchanges[key]; exchange != nil {
			return exchange.Name, true
		}
		return "", false
	})
	if err == nil {
		db.logger.Info("Complete refreshing chargers")
	}
	return err
}

func (db *RawDB) loadExchanges() {
	if db.db.Migrator().HasTable(&models.Exchange{}) {
		dbErr := db.db.AutoMigrate(&models.Exchange{})
		if dbErr != nil {
			panic(dbErr)
		}

		exchanges := make([]*models.Exchange, 0)

		db.logger.Info("Start loading exchanges from db")
		result := db.db.Find(&exchanges)
		db.logger.Infof("Loaded [%d] exchanges from db", result.RowsAffected)

		db.logger.Info("Start building exchanges map")
		for _, exchange := range exchanges {
			rawName := strings.TrimSpace(exchange.OriginName)
			if rawName == "" {
				rawName = strings.TrimSpace(exchange.Name)
			}
			newName := common.TrimExchangeName(rawName)
			if newName == "" {
				db.logger.Warnf("Skipping empty-name exchange row: [id=%d address=%s origin=%q name=%q]",
					exchange.ID, exchange.Address, exchange.OriginName, exchange.Name)
				continue
			}
			if exchange.Name != newName {
				db.logger.Infof("Exchange name re-trimmed: [%s] - [%s -> %s]",
					exchange.Address, exchange.Name, newName)
				exchange.Name = newName
				db.db.Model(exchange).Update("name", newName)
			}
			db.exchanges[exchange.Address] = exchange
		}

		// Resolve case-insensitive duplicates deterministically (e.g., "Kucoin" -> "KuCoin")
		canonical := make(map[string]string, len(db.exchanges))
		for _, exchange := range db.exchanges {
			low := strings.ToLower(exchange.Name)
			if preferCanonicalExchangeName(exchange.Name, canonical[low]) {
				canonical[low] = exchange.Name
			}
		}
		for _, exchange := range db.exchanges {
			resolved := canonical[strings.ToLower(exchange.Name)]
			if resolved != "" && exchange.Name != resolved {
				db.logger.Infof("Exchange name normalized: [%s] - [%s -> %s]",
					exchange.Address, exchange.Name, resolved)
				exchange.Name = resolved
				db.db.Model(exchange).Update("name", resolved)
			}
		}

		db.logger.Info("Complete building exchanges map")

		return
	}

	dbErr := db.db.AutoMigrate(&models.Exchange{})
	if dbErr != nil {
		panic(dbErr)
	}

	exchanges, err := net.GetExchanges()
	if err != nil {
		db.logger.Panicf("Unable to initialize exchange metadata without a cached copy: %v", err)
	}

	for _, exchange := range exchanges.Val {
		if exchange.OriginName == "" {
			exchange.OriginName = exchange.Name
		}
		trimmed := common.TrimExchangeName(exchange.OriginName)
		if trimmed == "" {
			continue
		}
		exchange.Name = db.resolveExchangeName(trimmed)
		db.db.Create(&exchange)
		db.exchanges[exchange.Address] = exchange
	}
}

// preferCanonicalExchangeName defines a deterministic total order among
// case-insensitively equal exchange names: prefer more uppercase letters
// (e.g. "CoinEx" over "Coinex", "XT.COM" over "XT.com"), breaking ties
// lexicographically so canonical choice never depends on Go map iteration order.
func preferCanonicalExchangeName(candidate, existing string) bool {
	if existing == "" {
		return candidate != ""
	}
	if candidate == "" {
		return false
	}
	cu, eu := countUpper(candidate), countUpper(existing)
	if cu != eu {
		return cu > eu
	}
	return candidate < existing
}

// resolveExchangeName resolves the canonical exchange name by checking existing exchanges.
// When a case-insensitive match is found, it prefers the canonical form chosen by
// preferCanonicalExchangeName and propagates upgrades to existing entries.
func (db *RawDB) resolveExchangeName(name string) string {
	trimmed := common.TrimExchangeName(name)
	if trimmed == "" {
		return ""
	}
	best := ""
	for _, e := range db.exchanges {
		if e != nil && strings.EqualFold(e.Name, trimmed) {
			if preferCanonicalExchangeName(e.Name, best) {
				best = e.Name
			}
		}
	}
	if best == "" {
		return trimmed
	}
	if preferCanonicalExchangeName(trimmed, best) {
		best = trimmed
	}
	upgraded := make(map[string]struct{})
	for _, ex := range db.exchanges {
		if ex != nil && strings.EqualFold(ex.Name, best) && ex.Name != best {
			upgraded[ex.Name] = struct{}{}
			ex.Name = best
		}
	}
	if db.db != nil {
		for oldName := range upgraded {
			db.db.Model(&models.Exchange{}).Where("name = ?", oldName).Update("name", best)
		}
	}
	return best
}

func countUpper(s string) int {
	n := 0
	for _, c := range s {
		if c >= 'A' && c <= 'Z' {
			n++
		}
	}
	return n
}

func (db *RawDB) Start() {
	db.loopWG.Add(3)
	go db.marketPairDepthStatisticsLoop()
	go db.cacheFlushLoop()
	go db.countLoop()
}

func (db *RawDB) Close() {
	close(db.quitCh)
	db.loopWG.Wait()

	db.chargerStore.FlushDirty()

	underDB, _ := db.db.DB()
	_ = underDB.Close()
}

func (db *RawDB) Report() {
	db.logger.Infof("Status report, chargers size [%d]", db.chargerStore.Len())
}

func (db *RawDB) IsExchange(addr string) bool {
	db.exchangeMu.RLock()
	defer db.exchangeMu.RUnlock()
	ex := db.exchanges[addr]
	return ex != nil && strings.TrimSpace(ex.Name) != ""
}

func (db *RawDB) GetExchange(addr string) *models.Exchange {
	db.exchangeMu.RLock()
	defer db.exchangeMu.RUnlock()
	if ex := db.exchanges[addr]; ex != nil && strings.TrimSpace(ex.Name) != "" {
		cp := *ex
		return &cp
	}
	return nil
}

func (db *RawDB) GetExchanges() map[string]*models.Exchange {
	db.exchangeMu.RLock()
	defer db.exchangeMu.RUnlock()
	snapshot := make(map[string]*models.Exchange, len(db.exchanges))
	for addr, ex := range db.exchanges {
		if ex != nil && strings.TrimSpace(ex.Name) != "" {
			cp := *ex
			snapshot[addr] = &cp
		}
	}
	return snapshot
}

func (db *RawDB) snapshotExchangeNames() map[string]string {
	db.exchangeMu.RLock()
	defer db.exchangeMu.RUnlock()
	exchanges := make(map[string]string, len(db.exchanges))
	for addr, exchange := range db.exchanges {
		if exchange != nil && strings.TrimSpace(exchange.Name) != "" {
			exchanges[addr] = exchange.Name
		}
	}
	return exchanges
}

func (db *RawDB) AddOrOverrideExchange(addr, name string) {
	db.exchangeMu.Lock()
	defer db.exchangeMu.Unlock()
	resolved := db.resolveExchangeName(common.TrimExchangeName(name))
	if resolved == "" {
		db.logger.Warnf("Ignoring AddOrOverrideExchange with empty normalized name: [%s - %q]", addr, name)
		return
	}
	if exchange, ok := db.exchanges[addr]; ok {
		db.logger.Infof("Updated exchange name: [%s] - [%s -> %s]", addr, exchange.Name, resolved)

		exchange.Name = resolved
		exchange.OriginName = name
		db.db.Save(exchange)
	} else {
		db.logger.Infof("Added exchange from asuka: [%s - %s]", addr, resolved)

		exchangeToSave := &models.Exchange{
			Address:    addr,
			Name:       resolved,
			OriginName: name,
			FromAsuka:  true,
		}
		db.db.Create(exchangeToSave)
		db.exchanges[addr] = exchangeToSave
	}
}

// TrackingDate returns the active UTC tracking date (YYMMDD) safely across goroutines.
func (db *RawDB) TrackingDate() string {
	db.trackingDateMu.RLock()
	defer db.trackingDateMu.RUnlock()
	return db.trackingDate
}

func (db *RawDB) setTrackingDate(date string) {
	db.trackingDateMu.Lock()
	db.trackingDate = date
	db.trackingDateMu.Unlock()
}

// Done returns a channel closed when RawDB begins shutting down (may be nil in tests).
func (db *RawDB) Done() <-chan struct{} {
	return db.quitCh
}

// HasTransactionsTable reports whether transactions_<date> exists in MySQL.
func (db *RawDB) HasTransactionsTable(ctx context.Context, date string) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	return db.db.WithContext(ctx).Migrator().HasTable("transactions_" + date)
}

func (db *RawDB) GetLastTrackedBlockNum() uint {
	return db.lastTrackedBlockNum
}

func (db *RawDB) GetLastTrackedBlockTime() int64 {
	return db.lastTrackedBlockTime
}

func (db *RawDB) isValidToken(token string) bool {
	_, ok := db.validTokens[token]
	return ok
}

func (db *RawDB) GetTokenName(addrOrName string) string {
	if len(addrOrName) == 34 {
		addr := addrOrName
		if name, ok := db.validTokens[addr]; ok {
			return name
		}
	} else {
		for _, tokenName := range db.validTokens {
			if strings.EqualFold(tokenName, addrOrName) {
				return tokenName
			}
		}
	}
	return ""
}

func (db *RawDB) GetTokenAddress(addrOrName string) string {
	if len(addrOrName) == 34 {
		return addrOrName
	}

	for addr, tokenName := range db.validTokens {
		if strings.EqualFold(tokenName, addrOrName) {
			return addr
		}
	}
	return ""
}

func (db *RawDB) GetTelegramBotChatID() int64 {
	var countedWeekMeta models.Meta
	db.db.Where(models.Meta{Key: models.TelegramBotChatID}).Attrs(models.Meta{Val: "0"}).FirstOrCreate(&countedWeekMeta)
	chatID, _ := strconv.ParseInt(countedWeekMeta.Val, 10, 64)
	return chatID
}

func (db *RawDB) GetVolumeReminders() []string {
	var volumeRemindersMeta models.Meta
	db.db.Where(models.Meta{Key: models.VolumeReminders}).Attrs(models.Meta{Val: ""}).FirstOrCreate(&volumeRemindersMeta)
	return strings.Fields(volumeRemindersMeta.Val)
}

func (db *RawDB) RawSQLQuery(sql string) ([]string, error) {
	rows, err := db.db.Raw(sql).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, errors.New("no rows found")
	}

	var (
		message  string
		messages []string
	)
	rowNum := 0
	for rows.Next() {
		rowNum++
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}

		var b strings.Builder
		b.WriteString(fmt.Sprintf("*************************** %d. row ***************************\n", rowNum))
		for i, col := range cols {
			v := vals[i]
			switch t := v.(type) {
			case nil:
				b.WriteString(fmt.Sprintf("%s: NULL\n", col))
			case []byte:
				b.WriteString(fmt.Sprintf("%s: %s\n", col, string(t)))
			default:
				b.WriteString(fmt.Sprintf("%s: %v\n", col, t))
			}
		}
		if len(message)+b.Len() > 4000 {
			messages = append(messages, message)
			message = ""
		}
		message += b.String()
	}

	if len(message) != 0 {
		messages = append(messages, message)
	}

	return messages, nil
}

func (db *RawDB) RawSQLQueryJSON(ctx context.Context, query string, limit int) (cols []string, rows [][]interface{}, truncated bool, err error) {
	rows = make([][]interface{}, 0)
	if txDates := extractTxTableDates(query); len(txDates) > 0 && db.db != nil {
		if inMySQL, archived, lookupErr := db.lookupTxTableStates(ctx, txDates); lookupErr == nil && len(archived) > 0 {
			allResolved := true
			for _, d := range txDates {
				if !inMySQL[d] && archived[d].TxDate == "" {
					allResolved = false
					break
				}
			}
			if allResolved {
				return db.rawSQLQueryDuckDB(ctx, query, limit, archived)
			}
		}
	}
	err = withCancelableConn(ctx, db.db, func(conn *sql.Conn) error {
		sqlRows, err := conn.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		defer sqlRows.Close()

		cols, err = sqlRows.Columns()
		if err != nil {
			return err
		}

		for sqlRows.Next() {
			if limit > 0 && len(rows) >= limit {
				truncated = true
				break
			}
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := sqlRows.Scan(ptrs...); err != nil {
				return err
			}
			for i, v := range vals {
				if b, ok := v.([]byte); ok {
					vals[i] = string(b)
				}
			}
			rows = append(rows, vals)
		}
		return sqlRows.Err()
	})
	if err != nil {
		return cols, rows, truncated, err
	}
	return cols, rows, truncated, nil
}

func (db *RawDB) TraverseTransactions(date string, batchSize int, handler func(*models.Transaction)) error {
	db.logger.Infof("Start traversing transactions for date [%s], batch size [%d]", date, batchSize)

	var (
		start   = time.Now()
		results = make([]*models.Transaction, 0)
		count   = 0
	)

	result := db.db.Table("transactions_"+date).
		Where("type <> ?", models.TransferType).
		FindInBatches(&results, batchSize, func(_ *gorm.DB, _ int) error {
			for _, tx := range results {
				handler(tx)

				count++
				if count%1_000_000 == 0 {
					db.logger.Infof("Traversed [%s] transactions", humanize.Comma(int64(count)))
				}
			}
			return nil
		})

	db.logger.Infof("Traversed [%d] transactions, cost: [%s], error: [%v]", result.RowsAffected, time.Since(start), result.Error)
	return result.Error
}

func (db *RawDB) GetBlockCntByDateDays(date time.Time, days int) int {
	if days <= 0 {
		return 0
	}
	type Record struct {
		ID     uint
		Height uint
	}

	dates := make([]string, days)
	for i := 0; i < days; i++ {
		dates[i] = date.AddDate(0, 0, i).Format("060102")
	}

	archived := make(map[string]models.TxArchiveDay)
	var archivedRows []models.TxArchiveDay
	if err := db.db.Where("tx_date IN ?", dates).Find(&archivedRows).Error; err == nil {
		for _, row := range archivedRows {
			archived[row.TxDate] = row
		}
	}

	var blockCnt uint
	for _, queryDate := range dates {
		if rec, ok := archived[queryDate]; ok {
			if rec.RowCount > 0 && rec.MaxHeight >= rec.MinHeight {
				blockCnt += uint(rec.MaxHeight - rec.MinHeight + 1)
			}
			continue
		}

		var first, last Record

		db.db.Table("transactions_" + queryDate).Order("id ASC").First(&first)
		db.db.Table("transactions_" + queryDate).Order("id DESC").First(&last)

		blockCnt += last.Height - first.Height + 1
	}

	return int(blockCnt)
}

func (db *RawDB) GetNetIncByDateDays(date time.Time, days int) int {
	generated := db.GetBlockCntByDateDays(date, days) * 136
	burned := int(db.GetTotalStatisticsByDateDays(date, days).Fee / 1e6)

	return generated - burned
}

var resourceStakeTypes = []int{12, 112, 54, 154, 55, 155, 59, 159}

var resourceDelegateTypes = []int{57, 157, 58, 158}

// DelegateTopPerType is the maximum supported /top_delegate result size. A
// global top-N across bandwidth and energy can only contain rows that are in
// the top N of their own type, so retaining this many per date/type is exact for
// every API request whose n is <= this value.
const DelegateTopPerType = 1000

func isStakeTransactionType(txType uint8) bool {
	switch txType {
	case 12, 112, 54, 154, 55, 155, 59, 159:
		return true
	default:
		return false
	}
}

func (db *RawDB) isResourceTransactionDayComplete(date string) bool {
	var count int64
	err := db.db.Model(&models.ResourceTransactionDay{}).
		Where("tx_date = ?", date).
		Count(&count).Error
	return err == nil && count > 0
}

func (db *RawDB) completedResourceTransactionDays(dates []string) map[string]bool {
	completed := make(map[string]bool)
	if len(dates) == 0 {
		return completed
	}
	var rows []models.ResourceTransactionDay
	if err := db.db.Where("tx_date IN ?", dates).Find(&rows).Error; err != nil {
		return completed
	}
	for _, row := range rows {
		completed[row.TxDate] = true
	}
	return completed
}

func (db *RawDB) GetTopDelegateRelatedTxsByDateAndN(date time.Time, n int, isUnDelegate bool) []*models.Transaction {
	if n < 0 {
		n = 0
	}

	table := "transactions_" + date.Format("060102")
	queryDate := date.Format("060102")

	bwType, energyType := 57, 157
	if isUnDelegate {
		bwType, energyType = 58, 158
	}

	// Once a day is backfilled, rank from the compact numeric read model. Its
	// (tx_date, type, amount DESC) index turns both branches into bounded index
	// scans and avoids sorting the multi-million-row canonical daily table. Keep
	// the per-type ORDER BY to the indexed columns; the outer sort only handles
	// at most 2*n rows and supplies deterministic tie-breakers.
	if n <= DelegateTopPerType && db.isResourceTransactionDayComplete(queryDate) {
		sql := "(SELECT height, tx_index AS `index`, type, owner_addr, to_addr, CAST(amount AS CHAR) AS amount " +
			"FROM resource_transactions WHERE tx_date = ? AND type = ? " +
			"ORDER BY resource_transactions.amount DESC LIMIT ?) " +
			"UNION ALL " +
			"(SELECT height, tx_index AS `index`, type, owner_addr, to_addr, CAST(amount AS CHAR) AS amount " +
			"FROM resource_transactions WHERE tx_date = ? AND type = ? " +
			"ORDER BY resource_transactions.amount DESC LIMIT ?) " +
			"ORDER BY CAST(amount AS UNSIGNED) DESC, height ASC, `index` ASC LIMIT ?"
		var txs []*models.Transaction
		db.db.Raw(sql, queryDate, bwType, n, queryDate, energyType, n, n).Scan(&txs)
		return txs
	}

	// Rank each resource type separately so MySQL serves each "ORDER BY amount
	// DESC LIMIT n" from idx_type_amount_num (type equality + amount order)
	// instead of filesorting every delegate row, then merge the two and take the
	// overall top-n. Same result as "type IN (a,b) ORDER BY amount DESC LIMIT n"
	// but an index scan rather than a full-table scan + filesort. The ORDER BY
	// must match txAmountExpr verbatim for the index to serve the sort.
	sql := fmt.Sprintf(
		"(SELECT * FROM `%s` WHERE type = %d ORDER BY "+txAmountExpr+" DESC LIMIT %d) "+
			"UNION ALL "+
			"(SELECT * FROM `%s` WHERE type = %d ORDER BY "+txAmountExpr+" DESC LIMIT %d) "+
			"ORDER BY "+txAmountExpr+" DESC, height ASC, `index` ASC LIMIT %d",
		table, bwType, n, table, energyType, n, n)

	var txs []*models.Transaction
	db.db.Raw(sql).Scan(&txs)
	return txs
}

func (db *RawDB) GetTopResourceRelatedTxsByDate(date time.Time) []*models.Transaction {
	var txs []*models.Transaction

	queryDate := date.Format("060102")
	db.db.Table("transactions_"+queryDate).
		Where("type IN ?", []int{54, 55, 57, 58, 154, 155, 157, 158}).
		Find(&txs)

	return txs
}

// GetStakeRelatedTxsByDateDays returns every freeze/unfreeze transaction in the
// [date, date+days) window: FreezeBalanceV2 (54), UnfreezeBalanceV2 (55),
// CancelAllUnfreezeV2 (59), legacy UnfreezeBalance (12), and their +100 ENERGY
// variants. These are the staking ops behind /top_stake; delegate (57/58) and
// legacy FreezeBalance (11) are deliberately excluded. A missing per-day table
// (gap in the window) contributes nothing rather than failing the whole query.
func (db *RawDB) GetStakeRelatedTxsByDateDays(date time.Time, days int) []*models.Transaction {
	if days < 1 {
		return nil
	}

	dates := make([]string, days)
	for i := range dates {
		dates[i] = date.AddDate(0, 0, i).Format("060102")
	}
	covered := db.completedResourceTransactionDays(dates)

	// Fetch all covered dates in one pass from the narrow table. Only the three
	// fields consumed by buildTopStake cross the DB boundary.
	var results []*models.Transaction
	coveredDates := make([]string, 0, len(covered))
	for _, d := range dates {
		if covered[d] {
			coveredDates = append(coveredDates, d)
		}
	}
	if len(coveredDates) > 0 {
		var narrow []*models.Transaction
		err := db.db.Model(&models.ResourceTransaction{}).
			Select("owner_addr, type, CAST(amount AS CHAR) AS amount").
			Where("tx_date IN ? AND type IN ?", coveredDates, resourceStakeTypes).
			Scan(&narrow).Error
		if err == nil {
			results = append(results, narrow...)
		} else {
			// A damaged/missing read model must degrade to the canonical data, not
			// silently return an incomplete ranking.
			covered = make(map[string]bool)
		}
	}

	// Dates not yet backfilled retain the old behavior. Run those daily queries
	// concurrently, but project only the columns used by the endpoint instead of
	// loading every field from the wide transaction row.
	const concurrency = 16
	perDay := make([][]*models.Transaction, days)
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

	for i := 0; i < days; i++ {
		if covered[dates[i]] {
			continue
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			var txs []*models.Transaction
			db.db.Table("transactions_"+dates[i]).
				Select("owner_addr, type, amount").
				Where("type IN ?", resourceStakeTypes).
				Find(&txs)
			perDay[i] = txs
		}(i)
	}
	wg.Wait()

	for _, txs := range perDay {
		results = append(results, txs...)
	}
	return results
}

func (db *RawDB) GetTxsByDateDaysContractResult(date time.Time, days int, contract string, result int) []*models.Transaction {
	var results []*models.Transaction

	for i := 0; i < days; i++ {
		var txs []*models.Transaction

		queryDate := date.AddDate(0, 0, i).Format("060102")
		if len(contract) > 0 {
			db.db.Table("transactions_"+queryDate).Where("type = 31 AND name = ? AND result = ?", contract, result).Find(&txs)
		} else {
			db.db.Table("transactions_"+queryDate).Where("type = 31 AND result = ?", result).Find(&txs)
		}

		if len(txs) != 0 {
			results = append(results, txs...)
		}
	}

	return results
}

func (db *RawDB) GetFromStatisticByDateDays(date time.Time, days int) map[string]*models.UserStatistic {
	return db.aggregateUserStatistic(date, days, "from_stats_")
}

// transferTablePrefix maps a direction to its daily stat-table prefix.
func transferTablePrefix(direction string) string {
	if direction == "to" {
		return "to_stats_"
	}
	return "from_stats_"
}

// whitelistTransferMetric guards a metric name that gets concatenated into SQL
// (ORDER BY / SUM). Unknown names fall back to trx_total so an arbitrary query
// value can never be injected. Mirrors models.UserStatistic.Metric.
func whitelistTransferMetric(metric string) string {
	switch metric {
	case "fee", "energy_total", "tx_total", "trx_total", "small_trx_total", "trc10_total", "usdt_total":
		return metric
	default:
		return "trx_total"
	}
}

func addUserStatMetric(s *models.UserStatistic, metric string, val int64) {
	switch metric {
	case "fee":
		s.Fee += val
	case "energy_total":
		s.EnergyTotal += val
	case "tx_total":
		s.TxTotal += val
	case "trx_total":
		s.TRXTotal += val
	case "small_trx_total":
		s.SmallTRXTotal += val
	case "trc10_total":
		s.TRC10Total += val
	case "usdt_total":
		s.USDTTotal += val
	case "delegate_total":
		s.DelegateTotal += val
	case "stake_total":
		s.StakeTotal += val
	case "vote_total":
		s.VoteTotal += val
	}
}

func networkTotalMetric(t *models.DailyNetworkTotal, metric string) int64 {
	switch metric {
	case "fee":
		return t.Fee
	case "energy_total":
		return t.EnergyTotal
	case "tx_total":
		return t.TxTotal
	case "trx_total":
		return t.TRXTotal
	case "small_trx_total":
		return t.SmallTRXTotal
	case "trc10_total":
		return t.TRC10Total
	case "usdt_total":
		return t.USDTTotal
	default:
		return 0
	}
}

// GetTopTransferStatsByDateDays returns the addresses that rank top-n by metric
// in the from_stats_/to_stats_ tables over [date, date+days), merged across the
// window. Finalized days in daily_summary_days are served from daily_address_top_n;
// remaining days use bounded per-day ORDER BY ... LIMIT scans under concurrency.
func (db *RawDB) GetTopTransferStatsByDateDays(date time.Time, days int, direction, metric string, n int) []*models.UserStatistic {
	if days < 1 || n < 1 {
		return nil
	}
	metric = whitelistTransferMetric(metric)
	prefix := transferTablePrefix(direction)

	// Over-fetch each day's pool so the cross-day merge converges to the true
	// top-n (see doc comment): n*10, floored at 1000 for small n.
	candidateK := n * 10
	if candidateK < 1000 {
		candidateK = 1000
	}

	dates := make([]string, days)
	for i := 0; i < days; i++ {
		dates[i] = date.AddDate(0, 0, i).Format("060102")
	}

	resultMap := make(map[string]*models.UserStatistic)
	var fallbackDates []string
	if candidateK <= DailyTopNLimit {
		completed := db.completedDailySummaryDays(context.Background(), dates)
		var doneDates []string
		for _, d := range dates {
			if completed[d] {
				doneDates = append(doneDates, d)
			} else {
				fallbackDates = append(fallbackDates, d)
			}
		}
		if len(doneDates) > 0 {
			var topRows []models.DailyAddressTopN
			if err := db.db.Where("tx_date IN ? AND direction = ? AND metric = ? AND rank_num <= ?",
				doneDates, direction, metric, candidateK).
				Find(&topRows).Error; err != nil {
				db.logger.Errorf("read daily_address_top_n (%s/%s): %v", direction, metric, err)
				fallbackDates = dates
				clear(resultMap)
			} else {
				for _, r := range topRows {
					existing, ok := resultMap[r.Address]
					if !ok {
						existing = models.NewUserStatistic(r.Address)
						resultMap[r.Address] = existing
					}
					addUserStatMetric(existing, metric, r.Value)
				}
			}
		}
	} else {
		fallbackDates = dates
	}

	if len(fallbackDates) > 0 {
		const concurrency = 16
		perDay := make([][]*models.UserStatistic, len(fallbackDates))
		sem := make(chan struct{}, concurrency)
		var wg sync.WaitGroup
		for i, queryDate := range fallbackDates {
			wg.Add(1)
			go func(i int, queryDate string) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				var dayStats []*models.UserStatistic
				if direction == "to" {
					var toRows []*models.ToStatistic
					db.db.Table(prefix+queryDate).Where("address <> ?", "total").Order(metric + " DESC").Limit(candidateK).Find(&toRows)
					dayStats = make([]*models.UserStatistic, len(toRows))
					for j, r := range toRows {
						u := models.NewUserStatistic(r.Address)
						u.Fee = r.Fee
						u.EnergyTotal = r.EnergyTotal
						u.TxTotal = r.TxTotal
						u.TRXTotal = r.TRXTotal
						u.SmallTRXTotal = r.SmallTRXTotal
						u.TRC10Total = r.TRC10Total
						u.USDTTotal = r.USDTTotal
						dayStats[j] = u
					}
				} else {
					db.db.Table(prefix+queryDate).Where("address <> ?", "total").Order(metric + " DESC").Limit(candidateK).Find(&dayStats)
				}
				perDay[i] = dayStats
			}(i, queryDate)
		}
		wg.Wait()

		for _, dayStats := range perDay {
			for _, s := range dayStats {
				if existing, ok := resultMap[s.Address]; ok {
					existing.Merge(s)
				} else {
					resultMap[s.Address] = s
				}
			}
		}
	}

	result := make([]*models.UserStatistic, 0, len(resultMap))
	for _, s := range resultMap {
		result = append(result, s)
	}
	return result
}

// GetTransferTotalByDateDays returns the exact network-wide metric total over the
// window — the concentration denominator. Finalized days read daily_network_totals
// in one batch; unbackfilled days read from_stats_ 'total' or SUM(to_stats_).
func (db *RawDB) GetTransferTotalByDateDays(date time.Time, days int, direction, metric string) int64 {
	if days < 1 {
		return 0
	}
	metric = whitelistTransferMetric(metric)
	isTo := direction == "to"

	dates := make([]string, days)
	for i := 0; i < days; i++ {
		dates[i] = date.AddDate(0, 0, i).Format("060102")
	}

	var total int64
	var fallbackDates []string
	completed := db.completedDailySummaryDays(context.Background(), dates)
	var doneDates []string
	for _, d := range dates {
		if completed[d] {
			doneDates = append(doneDates, d)
		} else {
			fallbackDates = append(fallbackDates, d)
		}
	}
	if len(doneDates) > 0 {
		var rows []models.DailyNetworkTotal
		if err := db.db.Where("tx_date IN ? AND direction = ?", doneDates, direction).Find(&rows).Error; err != nil {
			db.logger.Errorf("read daily_network_totals (%s): %v", direction, err)
			fallbackDates = dates
		} else {
			for i := range rows {
				total += networkTotalMetric(&rows[i], metric)
			}
		}
	}

	if len(fallbackDates) > 0 {
		const concurrency = 16
		perDay := make([]int64, len(fallbackDates))
		sem := make(chan struct{}, concurrency)
		var wg sync.WaitGroup
		for i, queryDate := range fallbackDates {
			wg.Add(1)
			go func(i int, queryDate string) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				if isTo {
					var v int64
					db.db.Table("to_stats_"+queryDate).Where("address <> ?", "total").
						Select("COALESCE(SUM(" + metric + "), 0)").Scan(&v)
					perDay[i] = v
				} else {
					var row models.UserStatistic
					db.db.Table("from_stats_"+queryDate).Where("address = ?", "total").Limit(1).Find(&row)
					v, _ := row.Metric(metric)
					perDay[i] = v
				}
			}(i, queryDate)
		}
		wg.Wait()

		for _, v := range perDay {
			total += v
		}
	}
	return total
}

// aggregateUserStatistic sums per-address UserStatistic rows from the daily
// <prefix><date> tables across the window, excluding the "total" summary row.
func (db *RawDB) aggregateUserStatistic(date time.Time, days int, prefix string) map[string]*models.UserStatistic {
	resultMap := make(map[string]*models.UserStatistic)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		db.logger.Infof("Start querying %s for date [%s]", prefix, queryDate)

		rows, err := db.db.Table(prefix+queryDate).Where("address <> ?", "total").Rows()
		if err != nil {
			db.logger.Infof("Finish querying %s for date [%s], query rows: 0, error: %v", prefix, queryDate, err)
			continue
		}
		var count int64
		for rows.Next() {
			dayStat := models.NewUserStatistic("")
			if scanErr := db.db.ScanRows(rows, dayStat); scanErr != nil {
				err = scanErr
				break
			}
			count++
			user := dayStat.Address
			if existing, ok := resultMap[user]; !ok {
				resultMap[user] = dayStat
			} else {
				existing.Merge(dayStat)
			}
		}
		if rowsErr := rows.Err(); rowsErr != nil && err == nil {
			err = rowsErr
		}
		_ = rows.Close()

		db.logger.Infof("Finish querying %s for date [%s], query rows: %d, error: %v", prefix, queryDate, count, err)
	}

	return resultMap
}

func (db *RawDB) GetFromStatisticByDateUserDays(date time.Time, user string, days int) *models.UserStatistic {
	result := models.NewUserStatistic(user)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		dayStat := models.NewUserStatistic("")
		db.db.Table("from_stats_"+queryDate).Where("address = ?", user).Limit(1).Find(dayStat)

		result.Merge(dayStat)
	}

	return result
}

func (db *RawDB) GetTopNFromStatisticByDateDays(date time.Time, days, n int, orderByField string) map[string]*models.UserStatistic {
	resultMap := make(map[string]*models.UserStatistic)
	if days < 1 || n < 1 {
		return resultMap
	}

	// Whitelist the order column — orderByField is concatenated directly into
	// ORDER BY, so an arbitrary query value would be a SQL injection vector.
	switch orderByField {
	case "fee", "delegate_total", "energy_total", "trx_total", "stake_total", "vote_total", "tx_total":
	default:
		orderByField = "fee"
	}

	dates := make([]string, days)
	for i := 0; i < days; i++ {
		dates[i] = date.AddDate(0, 0, i).Format("060102")
	}

	var fallbackDates []string
	if n <= DailyTopNLimit {
		fetchK := min(DailyTopNLimit, max(n*10, n))
		completed := db.completedDailySummaryDays(context.Background(), dates)
		var doneDates []string
		for _, d := range dates {
			if completed[d] {
				doneDates = append(doneDates, d)
			} else {
				fallbackDates = append(fallbackDates, d)
			}
		}
		if len(doneDates) > 0 {
			var topRows []models.DailyAddressTopN
			if err := db.db.Where("tx_date IN ? AND direction = 'from' AND metric = ? AND rank_num <= ?",
				doneDates, orderByField, fetchK).
				Find(&topRows).Error; err != nil {
				db.logger.Errorf("read daily_address_top_n (from/%s): %v", orderByField, err)
				fallbackDates = dates
				clear(resultMap)
			} else {
				for _, r := range topRows {
					existing, ok := resultMap[r.Address]
					if !ok {
						existing = models.NewUserStatistic(r.Address)
						resultMap[r.Address] = existing
					}
					addUserStatMetric(existing, orderByField, r.Value)
				}
			}
		}
	} else {
		fallbackDates = dates
	}

	for _, queryDate := range fallbackDates {
		dayStats := make([]*models.UserStatistic, 0)
		db.db.Table("from_stats_"+queryDate).Where("address <> ?", "total").Order(orderByField + " DESC").Limit(n).Find(&dayStats)

		for _, dayStat := range dayStats {
			user := dayStat.Address

			if _, ok := resultMap[user]; !ok {
				resultMap[user] = dayStat
			} else {
				resultMap[user].Merge(dayStat)
			}
		}
	}

	return resultMap
}

func (db *RawDB) GetFeeAndEnergyByDateUsers(date string, users []string) (int64, int64) {
	type result struct {
		F int64
		E int64
	}
	var res result
	db.db.Table("from_stats_"+date).Select("SUM(fee) AS f, SUM(energy_total) AS e").Where("address IN ?", users).Limit(1).Find(&res)
	return res.F, res.E
}

func (db *RawDB) GetTotalStatisticsByDateDays(date time.Time, days int) *models.UserStatistic {
	result := models.NewUserStatistic("")
	if days < 1 {
		return result
	}

	dates := make([]string, days)
	for i := 0; i < days; i++ {
		dates[i] = date.AddDate(0, 0, i).Format("060102")
	}

	covered := make(map[string]bool, len(dates))
	var rows []models.DailyTotalStatistic
	if err := db.db.Where("tx_date IN ?", dates).Find(&rows).Error; err == nil {
		for i := range rows {
			covered[rows[i].TxDate] = true
			result.Merge(rows[i].ToUserStatistic())
		}
	} else {
		db.logger.Errorf("read daily_total_statistics: %v", err)
	}

	for _, queryDate := range dates {
		if covered[queryDate] {
			continue
		}
		dayStat := models.NewUserStatistic("")
		db.db.Table("from_stats_"+queryDate).Where("address = ?", "total").Limit(1).Find(dayStat)
		result.Merge(dayStat)
	}
	return result
}

func (db *RawDB) GetTokenStatisticsByDateDaysToken(date time.Time, days int, token string) *models.TokenStatistic {
	tokenAddress := db.GetTokenAddress(token)
	if len(tokenAddress) == 0 {
		db.logger.Errorf("Token address not found for token [%s]", token)
		return nil
	}

	result := &models.TokenStatistic{}
	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		var dayStat models.TokenStatistic
		db.db.Table("token_stats_"+queryDate).Where("address = ?", tokenAddress).Limit(1).Find(&dayStat)

		result.Merge(&dayStat)
	}
	return result.Fill()
}

func (db *RawDB) GetTokenStatisticsByDateDays(date time.Time, days int) map[string]*models.TokenStatistic {
	resultMap := make(map[string]*models.TokenStatistic)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		var dayStats []*models.TokenStatistic
		db.db.Table("token_stats_"+queryDate).Where("address <> ?", "total").Find(&dayStats)

		for _, dayStat := range dayStats {
			if _, ok := resultMap[dayStat.Address]; !ok {
				resultMap[dayStat.Address] = dayStat
			} else {
				resultMap[dayStat.Address].Merge(dayStat)
			}
		}
	}

	return resultMap
}

func (db *RawDB) GetUserTokenStatisticsByDateDaysToken(date time.Time, days int, token string, cond string) map[string]*models.UserTokenStatistic {
	tokenAddress := db.GetTokenAddress(token)
	if len(tokenAddress) == 0 {
		db.logger.Errorf("Token address not found for token [%s]", token)
		return nil
	}

	resultMap := make(map[string]*models.UserTokenStatistic)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		var dayStats []*models.UserTokenStatistic
		query := db.db.Table("user_token_stats_"+queryDate).Where("token = ?", tokenAddress)
		if cond != "" {
			query = query.Where(cond)
		}
		query.Find(&dayStats)

		for _, dayStat := range dayStats {
			if _, ok := resultMap[dayStat.User]; !ok {
				dayStat.Token = ""
				resultMap[dayStat.User] = dayStat
			} else {
				resultMap[dayStat.User].Merge(dayStat)
			}
		}
	}

	return resultMap
}

func (db *RawDB) GetUserTokenStatisticsByDateDaysUserToken(date time.Time, days int, user, token string) map[string]*models.UserTokenStatistic {
	resultMap := make(map[string]*models.UserTokenStatistic)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		var dayStats []*models.UserTokenStatistic
		db.db.Table("user_token_stats_"+queryDate).Where("user = ? AND token = ?", user, token).Find(&dayStats)

		for _, dayStat := range dayStats {
			if _, ok := resultMap[dayStat.User]; !ok {
				dayStat.Token = ""
				resultMap[dayStat.User] = dayStat
			} else {
				resultMap[dayStat.User].Merge(dayStat)
			}
		}
	}

	return resultMap
}

func (db *RawDB) GetTransferSummary(date time.Time, days int, addresses []string, token string, minAmountLen int) (inCount, outCount int64, inAmount, outAmount *big.Int) {
	inAmount = big.NewInt(0)
	outAmount = big.NewInt(0)

	type aggResult struct {
		Cnt   int64
		Total string
	}

	for i := 0; i < days; i++ {
		tableName := "transactions_" + date.AddDate(0, 0, i).Format("060102")

		var inRes aggResult
		db.db.Table(tableName).
			Select("COUNT(*) as cnt, CAST(COALESCE(SUM(CAST(amount AS DECIMAL(65,0))), 0) AS CHAR) as total").
			Where("to_addr IN ? AND name = ? AND LENGTH(amount) >= ?", addresses, token, minAmountLen).
			Scan(&inRes)
		inCount += inRes.Cnt
		if amt, ok := new(big.Int).SetString(inRes.Total, 10); ok {
			inAmount.Add(inAmount, amt)
		}

		var outRes aggResult
		db.db.Table(tableName).
			Select("COUNT(*) as cnt, CAST(COALESCE(SUM(CAST(amount AS DECIMAL(65,0))), 0) AS CHAR) as total").
			Where("from_addr IN ? AND name = ? AND LENGTH(amount) >= ?", addresses, token, minAmountLen).
			Scan(&outRes)
		outCount += outRes.Cnt
		if amt, ok := new(big.Int).SetString(outRes.Total, 10); ok {
			outAmount.Add(outAmount, amt)
		}
	}

	return
}

func (db *RawDB) GetExchangeResourceStatisticsByDate(date time.Time) map[string]*models.ExchangeResourceStatistic {
	resultMap := make(map[string]*models.ExchangeResourceStatistic)

	var rows []*models.ExchangeResourceStatistic
	db.db.Where("date = ?", date.Format("060102")).Find(&rows)

	for _, row := range rows {
		if _, ok := resultMap[row.Name]; !ok {
			resultMap[row.Name] = &models.ExchangeResourceStatistic{
				Date: row.Date,
				Name: row.Name,
			}
		}
		resultMap[row.Name].Merge(row)
	}
	return resultMap
}

func (db *RawDB) GetExchangeStatisticsByDateDays(date time.Time, days int) map[string]*models.ExchangeStatistic {
	resultMap := make(map[string]*models.ExchangeStatistic)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		var dayStats []*models.ExchangeStatistic
		db.db.Where("date = ? AND token = ?", queryDate, "_").Find(&dayStats)

		for _, dayStat := range dayStats {
			if _, ok := resultMap[dayStat.Name]; !ok {
				resultMap[dayStat.Name] = models.NewExchangeStatistic("", dayStat.Name, "")
			}
			resultMap[dayStat.Name].Merge(dayStat)
		}
	}
	return resultMap
}

func (db *RawDB) GetExchangeTokenStatisticsByDateDays(date time.Time, days int) map[string]map[string]*models.ExchangeStatistic {
	resultMap := make(map[string]map[string]*models.ExchangeStatistic)
	resultMap["All"] = make(map[string]*models.ExchangeStatistic)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i)

		var dayStats []*models.ExchangeStatistic
		db.db.Where("date = ? AND token NOT IN ?", queryDate.Format("060102"), []string{"Special", "_"}).Find(&dayStats)

		for _, es := range dayStats {
			if _, ok := resultMap[es.Name]; !ok {
				resultMap[es.Name] = make(map[string]*models.ExchangeStatistic)
			}

			tokenName := db.GetTokenName(es.Token)

			if _, ok := resultMap[es.Name][tokenName]; !ok {
				resultMap[es.Name][tokenName] = models.NewExchangeStatistic("", "", "")
			}
			resultMap[es.Name][tokenName].Merge(es)

			if _, ok := resultMap["All"][tokenName]; !ok {
				resultMap["All"][tokenName] = models.NewExchangeStatistic("", "", "")
			}
			resultMap["All"][tokenName].Merge(es)
		}
	}

	return resultMap
}

func (db *RawDB) GetFungibleTokenStatisticsByDateDaysTokenType(date time.Time, days int, token, typeName string) []*models.FungibleTokenStatistic {
	var results []*models.FungibleTokenStatistic

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i).Format("060102")

		var dayStat *models.FungibleTokenStatistic
		db.db.Where("date = ? AND address = ? AND type = ?", queryDate, token, typeName).Find(&dayStat)

		results = append(results, dayStat)
	}

	return results
}

func (db *RawDB) GetAvgFungibleTokenStatisticsByDateDaysTokenType(date time.Time, days int, token, typeName string) *models.FungibleTokenStatistic {
	startDate := date.Format("060102")
	endDate := date.AddDate(0, 0, days).Format("060102")

	var avgStat *models.FungibleTokenStatistic
	db.db.Select("round(AVG(count)) AS count, "+
		"ROUND(AVG(CAST(amount_sum AS UNSIGNED))) AS amount_sum, "+
		"ROUND(AVG(unique_user)) AS unique_user").
		Where("date >= ? AND date < ? AND address = ? AND type = ?", startDate, endDate, token, typeName).
		Find(&avgStat)

	return avgStat
}

func (db *RawDB) GetOpenPriceByTokenDate(token string, date time.Time) float64 {
	return db.getAvgOpenOrClosePriceByTokenDateDays(token, date, 1, false)
}

func (db *RawDB) GetClosePriceByTokenDate(token string, date time.Time) float64 {
	return db.getAvgOpenOrClosePriceByTokenDateDays(token, date, 1, true)
}

func (db *RawDB) GetAvgOpenPriceByTokenDateDays(token string, date time.Time, days int) float64 {
	return db.getAvgOpenOrClosePriceByTokenDateDays(token, date, days, false)
}

func (db *RawDB) GetAvgClosePriceByTokenDateDays(token string, date time.Time, days int) float64 {
	return db.getAvgOpenOrClosePriceByTokenDateDays(token, date, days, true)
}

// getAvgOpenOrClosePriceByTokenDateDays Query the earliest or latest Binance/HTX-[Token]/USDT price of the day
func (db *RawDB) getAvgOpenOrClosePriceByTokenDateDays(token string, date time.Time, days int, isClose bool) float64 {
	if days <= 0 {
		db.logger.Warnf("Invalid days [%d] for calculating average open or close price of token [%s]", days, token)
		return 0.0
	}

	exchangeName := "Binance"
	if token == "sTRX" {
		exchangeName = "HTX"
	}

	order := "ASC"
	if isClose {
		order = "DESC"
	}

	var priceSum float64
	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i)
		queryDateDBName := "market_pair_statistics_" + queryDate.Format("0601")

		var price float64
		db.db.Table(queryDateDBName).
			Select("price").
			Where("price <> 0 AND datetime LIKE ? AND exchange_name = ? AND pair = ?",
				queryDate.Format("02")+"%", exchangeName, token+"/USDT").
			Order("id " + order).Limit(1).Find(&price)

		if price > 0 {
			priceSum += price
		} else {
			days -= 1
			priceType := "open"
			if isClose {
				priceType = "close"
			}
			db.logger.Warnf("No valid %s price found for token [%s] on date [%s]", priceType, token, queryDate.Format("060102"))
		}
	}

	if days == 0 {
		return 0.0
	}

	return priceSum / float64(days)
}

func (db *RawDB) GetAvgTokenPriceByDateDays(token string, date time.Time, days int) float64 {
	if days <= 0 {
		db.logger.Warnf("Invalid days [%d] for calculating average price of token [%s]", days, token)
		return 0.0
	}

	exchangeName := "Binance"
	if token == "sTRX" {
		exchangeName = "HTX"
	}

	var priceSum float64
	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i)
		queryDateDBName := "market_pair_statistics_" + queryDate.Format("0601")

		var avgPrice float64
		db.db.Table(queryDateDBName).
			Select("avg(price)").
			Where("price <> 0 AND datetime LIKE ? AND exchange_name = ? AND pair = ?",
				queryDate.Format("02")+"%", exchangeName, token+"/USDT").
			Find(&avgPrice)

		if avgPrice > 0 {
			priceSum += avgPrice
		} else {
			db.logger.Warnf("No valid price found for token [%s] on date [%s]", token, queryDate.Format("060102"))
		}
	}

	return priceSum / float64(days)
}

func (db *RawDB) GetTokenPriceRangeByDateDays(token string, date time.Time, days int) (float64, float64) {
	if days <= 0 {
		db.logger.Warnf("Invalid days [%d] for calculating price range of token [%s]", days, token)
		return 0.0, 0.0
	}

	exchangeName := "Binance"
	if token == "sTRX" {
		exchangeName = "HTX"
	}

	var (
		lowPrice  float64
		highPrice float64
	)

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i)
		queryDateDBName := "market_pair_statistics_" + queryDate.Format("0601")

		var minPrice, maxPrice float64
		row := db.db.Table(queryDateDBName).
			Select("MIN(price) AS min_price, MAX(price) AS max_price").
			Where("price <> 0 AND datetime LIKE ? AND exchange_name = ? AND pair = ?",
				queryDate.Format("02")+"%", exchangeName, token+"/USDT").
			Row()

		if err := row.Scan(&minPrice, &maxPrice); err != nil {
			db.logger.Warnf("Error scanning price range for token [%s] on date [%s]: %v", token, queryDate.Format("060102"), err)
			continue
		}
		if minPrice > 0 {
			if lowPrice == 0 || minPrice < lowPrice {
				lowPrice = minPrice
			}
		}
		if maxPrice > 0 {
			if highPrice == 0 || maxPrice > highPrice {
				highPrice = maxPrice
			}
		}
	}

	return lowPrice, highPrice
}

func (db *RawDB) GetMarketPairRulesByToken(token string) []*models.Rule {
	var rules []*models.Rule
	db.db.Where("pair LIKE ?", "%"+token+"/%").Find(&rules)
	return rules
}

func (db *RawDB) GetMarketPairRulesStatsByTokenDateDays(token string, date time.Time, days int) map[string]*models.Rule {
	var rules []*models.Rule
	db.db.Where("pair LIKE ?", "%"+token+"/%").Find(&rules)

	rulesStats := make(map[string]*models.Rule)
	for _, rule := range rules {
		// Special handling for APENFT pair
		pair, _ := strings.CutPrefix(rule.Pair, "APE")
		rulesStats[rule.ExchangeName+"-"+pair] = rule
	}

	if len(rulesStats) == 0 {
		return nil
	}

	for _, marketPair := range db.GetMarketPairStatistics(date, days, token) {
		// Special handling for APENFT pair
		pair, _ := strings.CutPrefix(marketPair.Pair, "APE")
		key := marketPair.ExchangeName + "-" + pair
		if ruleStat, ok := rulesStats[key]; ok {
			ruleStat.DepthUsdPositiveTwoSum += marketPair.DepthUsdPositiveTwo
			ruleStat.DepthUsdNegativeTwoSum += marketPair.DepthUsdNegativeTwo
			ruleStat.VolumeSum += marketPair.Volume
			ruleStat.HitsCount++

			if marketPair.DepthUsdPositiveTwo < ruleStat.DepthUsdPositiveTwo {
				ruleStat.DepthPositiveBrokenCount++
			}
			if marketPair.DepthUsdNegativeTwo < ruleStat.DepthUsdNegativeTwo {
				ruleStat.DepthNegativeBrokenCount++
			}
			if marketPair.Volume < ruleStat.Volume {
				ruleStat.VolumeBrokenCount++
			}
		}
	}

	return rulesStats
}

func (db *RawDB) GetMarketPairRuleByExchangePair(exchangeName, pair string) *models.Rule {
	var rule models.Rule
	db.db.Where("exchange_name = ? AND pair = ?", exchangeName, pair).Find(&rule)
	return &rule
}

func (db *RawDB) GetMarketPairRuleByID(id int) (*models.Rule, bool) {
	var rule models.Rule
	result := db.db.Where("id = ?", id).Find(&rule)
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return nil, false
	}
	return &rule, true
}

func (db *RawDB) GetAllMarketPairRules() []*models.Rule {
	var rules []*models.Rule
	db.db.Find(&rules)
	return rules
}

func (db *RawDB) ContainExchangeAndPairInMarketPairStatistics(exchangeName, pair string) bool {
	queryDBName := "market_pair_statistics_" + time.Now().Format("0601")

	var count int64
	db.db.Table(queryDBName).
		Where("exchange_name = ? AND pair = ?", exchangeName, pair).
		Count(&count)

	return count > 0
}

func (db *RawDB) GetMarketPairStatistics(data time.Time, days int, token string) []*models.MarketPairStatistic {
	var stats []*models.MarketPairStatistic

	for i := 0; i < days; i++ {
		queryDate := data.AddDate(0, 0, i+1)
		queryDBName := "market_pair_statistics_" + queryDate.Format("0601")

		var dayStats []*models.MarketPairStatistic
		db.db.Table(queryDBName).
			Where("datetime LIKE ? AND token = ?", queryDate.Format("02")+"%", token).
			Find(&dayStats)

		stats = append(stats, dayStats...)
	}

	return stats
}

func (db *RawDB) GetMergedMarketPairStatistics(date time.Time, days int, token string, queryDepth, groupByExchange bool) map[string]*models.MarketPairStatistic {
	resultMap := make(map[string]*models.MarketPairStatistic)

	var (
		totalVolume float64
		emptyDays   int
	)
	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i+1)
		queryDBName := "market_pair_statistics_" + queryDate.Format("0601")

		// First query the earliest datetime of the day
		var earliestDatetime string
		db.db.Table(queryDBName).
			Select("datetime").
			Where("datetime LIKE ? AND token = ? AND percent > 0", queryDate.Format("02")+"%", token).
			Order("datetime").Limit(1).
			Find(&earliestDatetime)

		// Then query the volume statistics
		var volumeStats []*models.MarketPairStatistic
		db.db.Table(queryDBName).
			Select("exchange_name", "pair", "volume").
			Where("datetime = ? AND token = ? AND percent > 0 AND volume > 0", earliestDatetime, token).
			Find(&volumeStats)

		if len(volumeStats) == 0 {
			emptyDays += 1
			continue
		}

		for _, dayStat := range volumeStats {
			key := dayStat.ExchangeName + "-" + dayStat.Pair
			if groupByExchange {
				key = dayStat.ExchangeName
			}

			if _, ok := resultMap[key]; !ok {
				resultMap[key] = dayStat
			} else {
				resultMap[key].Volume += dayStat.Volume
			}

			totalVolume += dayStat.Volume
		}

		if queryDepth {
			today := date.AddDate(0, 0, i)
			todayDBName := "market_pair_statistics_" + today.Format("0601")

			var depthStats []*models.MarketPairStatistic
			db.db.Table(todayDBName).
				Where("datetime = ? AND token = ?", generateMarketPairDepthDailyKey(today), token).
				Find(&depthStats)

			for _, depthStat := range depthStats {
				key := depthStat.ExchangeName + "-" + depthStat.Pair
				if groupByExchange {
					key = depthStat.ExchangeName
				}

				if _, ok := resultMap[key]; !ok {
					resultMap[key] = depthStat
				} else {
					resultMap[key].DepthUsdPositiveTwo += depthStat.DepthUsdPositiveTwo
					resultMap[key].DepthUsdNegativeTwo += depthStat.DepthUsdNegativeTwo
				}
			}
		}
	}

	days -= emptyDays
	if days != 0 {
		totalVolume /= float64(days)
		for _, stat := range resultMap {
			stat.Datetime = ""
			stat.Token = ""
			stat.Volume /= float64(days)
			stat.Percent = stat.Volume / totalVolume
			stat.DepthUsdPositiveTwo /= float64(days)
			stat.DepthUsdNegativeTwo /= float64(days)
		}
	}

	resultMap["Total"] = &models.MarketPairStatistic{
		ExchangeName: "Total",
		Volume:       totalVolume,
	}

	return resultMap
}

func (db *RawDB) GetMarketPairDailyVolumesByDateDaysToken(date time.Time, days int, token string) map[string]*models.MarketPairStatistic {
	resultMap := make(map[string]*models.MarketPairStatistic)

	actualDays := days
	for i := 1; i <= days; i++ {
		queryDate := date.AddDate(0, 0, i)
		todayDBName := "market_pair_statistics_" + queryDate.Format("0601")

		var todayStats []*models.MarketPairStatistic
		result := db.db.Table(todayDBName).Select("exchange_name", "pair", "reputation", "volume", "percent").
			Where("datetime = ? AND token = ?", queryDate.Format("02")+"0000", token).Find(&todayStats)

		if result.Error != nil {
			actualDays -= 1
			db.logger.Errorf("Failed to query market pair statistics for date [%s], error: %v", queryDate.Format("060102"), result.Error)
			continue
		}

		for _, dayStat := range todayStats {
			if dayStat.Percent == 0 {
				continue
			}

			key := dayStat.ExchangeName + "-" + dayStat.Pair
			if _, ok := resultMap[key]; !ok {
				resultMap[key] = dayStat
			} else {
				resultMap[key].Reputation += dayStat.Reputation
				resultMap[key].Volume += dayStat.Volume
			}
		}
	}

	if actualDays == 0 {
		return resultMap
	}

	for key, stat := range resultMap {
		if stat.Reputation/float64(actualDays) < 0.76 {
			delete(resultMap, key)
			continue
		}

		stat.Percent = 0
		stat.Reputation = 0
		stat.Volume /= float64(actualDays)
	}

	return resultMap
}

func (db *RawDB) GetMarketPairAverageDepthsByDateDaysToken(date time.Time, days int, token string) map[string]*models.MarketPairStatistic {
	mpsMap := make(map[string]*models.MarketPairStatistic)
	dateMap := make(map[string]bool)

	actualDays := days
	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i)
		dbNameSuffix := queryDate.Format("0601")
		todayDBName := "market_pair_statistics_" + dbNameSuffix

		var todayStats []*models.MarketPairStatistic
		result := db.db.Table(todayDBName).Where("datetime LIKE ?", queryDate.Format("02")+"%").Find(&todayStats)

		if result.Error != nil {
			actualDays -= 1
			db.logger.Errorf("Failed to query market pair statistics for date [%s], error: %v", queryDate.Format("060102"), result.Error)
			continue
		}

		for _, dayStat := range todayStats {
			if dayStat.Percent == 0 || dayStat.Token != token {
				continue
			}

			if _, ok := dateMap[dbNameSuffix+dayStat.Datetime]; !ok {
				dateMap[dbNameSuffix+dayStat.Datetime] = true
			}

			key := dayStat.ExchangeName + "-" + dayStat.Pair
			if _, ok := mpsMap[key]; !ok {
				mpsMap[key] = dayStat
			} else {
				mpsMap[key].Reputation += dayStat.Reputation
				mpsMap[key].DepthUsdPositiveTwo += dayStat.DepthUsdPositiveTwo
				mpsMap[key].DepthUsdNegativeTwo += dayStat.DepthUsdNegativeTwo
			}
		}
	}

	resultMap := make(map[string]*models.MarketPairStatistic)

	if actualDays == 0 {
		return resultMap
	}

	for key, stat := range mpsMap {
		if stat.Reputation/float64(actualDays) < 0.76 {
			continue
		}

		resultMap[key] = &models.MarketPairStatistic{
			ExchangeName:        stat.ExchangeName,
			Pair:                stat.Pair,
			DepthUsdPositiveTwo: stat.DepthUsdPositiveTwo / float64(len(dateMap)),
			DepthUsdNegativeTwo: stat.DepthUsdNegativeTwo / float64(len(dateMap)),
		}
	}

	return resultMap
}

func (db *RawDB) GetTokenListingStatistic(date time.Time, token string) *models.TokenListingStatistic {
	queryDateDBName := "token_listing_statistics_" + date.Format("0601")

	var todayStat models.TokenListingStatistic
	db.db.Table(queryDateDBName).
		Where("datetime LIKE ? AND token = ?", date.Format("02")+"%", strings.ToUpper(token)).
		Order("datetime").Limit(1).
		Find(&todayStat)

	todayStat.Datetime = date.Format("2006-01-02")
	return &todayStat
}

func (db *RawDB) GetHoldingsStatistic(date time.Time, user, token string) *models.HoldingsStatistic {
	var stat models.HoldingsStatistic
	db.db.Where("date = ? AND user = ? AND token = ?", date.Format("060102"), user, token).Find(&stat)
	return &stat
}

func (db *RawDB) GetUSDTSupplyByDate(date time.Time) []*models.USDTSupplyStatistic {
	var stats []*models.USDTSupplyStatistic
	db.db.Where("datetime = ?", date.Format("060102")+"00").Find(&stats)
	return stats
}

func (db *RawDB) GetUSDTSupplyByDateChain(date time.Time, chain string) *models.USDTSupplyStatistic {
	var stat *models.USDTSupplyStatistic
	db.db.Where("datetime = ? AND chain = ?", date.Format("060102")+"00", chain).Find(&stat)
	return stat
}

func (db *RawDB) GetPhishingStatisticsByDate(date string) *models.PhishingStatistic {
	var phishingStatistic models.PhishingStatistic
	db.db.Where("date = ?", date).Limit(1).Find(&phishingStatistic)
	return &phishingStatistic
}

func (db *RawDB) GetUSDTStorageStatisticsByDateDays(date time.Time, days int) *models.USDTStorageStatistic {
	result := &models.USDTStorageStatistic{}

	for i := 0; i < days; i++ {
		queryDate := date.AddDate(0, 0, i)

		var dayStat models.USDTStorageStatistic
		db.db.Where("date = ?", queryDate.Format("060102")).Limit(1).Find(&dayStat)

		result.Merge(&dayStat)
	}

	return result
}

func (db *RawDB) SaveTelegramChatID(chatID int64) {
	db.db.Model(&models.Meta{}).Where(models.Meta{Key: models.TelegramBotChatID}).Update("val", strconv.FormatInt(chatID, 10))
	db.logger.Infof("Saved Telegram chat ID: [%d]", chatID)
}

func (db *RawDB) SaveCharger(from, to, token string) {
	// Filter invalid token charger
	if _, ok := db.validTokens[token]; !ok {
		return
	}

	// Resolve exchange membership under RLock and release before acquiring
	// chargerStore.mu to keep lock ordering strictly exchangeMu -> chargerStore.mu.
	db.exchangeMu.RLock()
	_, fromIsExchange := db.exchanges[from]
	toExchange := db.exchanges[to]
	toIsExchange := toExchange != nil
	toName := ""
	if toIsExchange {
		toName = toExchange.Name
	}
	db.exchangeMu.RUnlock()

	// Filter exchange address
	if fromIsExchange {
		return
	}

	db.chargerStore.ApplyCharge(from, to, toIsExchange, toName)

	if db.chargerStore.DirtyLen() >= 200 {
		db.chargerStore.FlushDirty()
	}
}

func (db *RawDB) SaveTransactions(transactions []*models.Transaction) error {
	if len(transactions) == 0 {
		return nil
	}

	trackingDate := db.TrackingDate()
	dbName := "transactions_" + trackingDate
	if db.createTxTableIfNotExist(dbName) {
		db.ensureIndex(dbName, txAmountIndexName, txAmountIndexCols)
	}

	resourceTxs := make([]*models.ResourceTransaction, 0)
	for _, tx := range transactions {
		if !isStakeTransactionType(tx.Type) {
			continue
		}
		amount, err := strconv.ParseUint(tx.Amount.String(), 10, 64)
		if err != nil {
			return fmt.Errorf("resource tx %d/%d has invalid amount %q: %w",
				tx.Height, tx.Index, tx.Amount.String(), err)
		}
		resourceTxs = append(resourceTxs, &models.ResourceTransaction{
			TxDate:    trackingDate,
			Height:    tx.Height,
			Index:     tx.Index,
			Type:      tx.Type,
			OwnerAddr: tx.OwnerAddr,
			ToAddr:    tx.ToAddr,
			Amount:    amount,
		})
	}

	// Keep the canonical row and the stake subset atomic. Delegate rows are
	// ranked from the finalized canonical day and only its top slice is copied;
	// current-day /top_delegate reads continue to use the canonical table.
	return db.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Table(dbName).Create(transactions).Error; err != nil {
			return err
		}
		if len(resourceTxs) == 0 {
			return nil
		}
		return tx.Create(resourceTxs).Error
	})
}

// BackfillResourceTransactions projects a finalized date range from the
// canonical daily transaction tables into the compact resource read model. It
// is idempotent and deliberately refuses the active/future tracking day, which
// may still be receiving blocks.
func (db *RawDB) BackfillResourceTransactions(start time.Time, days int) error {
	if days < 1 {
		return fmt.Errorf("days must be positive")
	}
	curTrackingDate := db.TrackingDate()
	for i := 0; i < days; i++ {
		date := start.AddDate(0, 0, i).Format("060102")
		if curTrackingDate != "" && date >= curTrackingDate {
			return fmt.Errorf("date %s is not finalized (tracking date %s)", date, curTrackingDate)
		}
		if err := db.backfillResourceTransactionsForDate(date); err != nil {
			return err
		}
	}
	return nil
}

func (db *RawDB) backfillResourceTransactionsForDate(date string) error {
	return backfillResourceTransactionsForDateDB(db.db, db.logger, date)
}

func backfillResourceTransactionsForDateDB(gdb *gorm.DB, log *zap.SugaredLogger, date string) error {
	if _, err := time.Parse("060102", date); err != nil {
		return fmt.Errorf("invalid resource backfill date %q: %w", date, err)
	}
	table := "transactions_" + date
	hasSource := gdb.Migrator().HasTable(table)

	return gdb.Transaction(func(tx *gorm.DB) error {
		// Rebuild, rather than append, so rerunning this command also compacts dates
		// produced by the original all-resource implementation.
		if err := tx.Where("tx_date = ?", date).Delete(&models.ResourceTransaction{}).Error; err != nil {
			return fmt.Errorf("clear resource transactions for %s: %w", date, resultErrorOrErr(err))
		}

		var copied int64
		if hasSource {
			// Stake/unstake volume is small and /top_stake aggregates every matching
			// row, so retain that subset in full.
			stakeSQL := "INSERT IGNORE INTO resource_transactions " +
				"(tx_date, height, tx_index, type, owner_addr, to_addr, amount) " +
				"SELECT ?, height, `index`, type, owner_addr, to_addr, " + txAmountExpr + " " +
				"FROM `" + table + "` WHERE type IN (12,112,54,154,55,155,59,159)"
			result := tx.Exec(stakeSQL, date)
			if result.Error != nil {
				return fmt.Errorf("backfill stake transactions for %s: %w", date, result.Error)
			}
			copied += result.RowsAffected

			// /top_delegate merges two types and asks for at most
			// DelegateTopPerType rows. Keeping that many per individual type is
			// therefore exact while avoiding millions of redundant daily rows.
			delegateSQL := "INSERT IGNORE INTO resource_transactions " +
				"(tx_date, height, tx_index, type, owner_addr, to_addr, amount) " +
				"SELECT ?, height, `index`, type, owner_addr, to_addr, " + txAmountExpr + " " +
				"FROM `" + table + "` WHERE type = ? " +
				"ORDER BY " + txAmountExpr + " DESC LIMIT ?"
			for _, txType := range resourceDelegateTypes {
				result = tx.Exec(delegateSQL, date, txType, DelegateTopPerType)
				if result.Error != nil {
					return fmt.Errorf("backfill delegate type %d for %s: %w", txType, date, result.Error)
				}
				copied += result.RowsAffected
			}
			if log != nil {
				log.Infof("Backfilled [%d] compact resource transactions for [%s]", copied, date)
			}
		}

		// A finalized missing source table is a legitimate empty/gap day. Mark it
		// complete so future range queries do not repeatedly probe a nonexistent
		// table.
		if err := tx.Exec(
			"INSERT IGNORE INTO resource_transaction_days (tx_date) VALUES (?)", date,
		).Error; err != nil {
			return fmt.Errorf("mark resource transaction day %s: %w", date, err)
		}
		return nil
	})
}

func resultErrorOrErr(err error) error { return err }

func (db *RawDB) SaveMarketPairRule(rule *models.Rule) {
	result := db.db.Save(rule)
	if result.Error != nil {
		db.logger.Warnf("Save market pair rule error: [%s]", result.Error.Error())
	}
}

func (db *RawDB) SaveMarketPairStatistics(token, originData string, marketPairs []*models.MarketPairStatistic) {
	statsDBName := "market_pair_statistics_" + time.Now().Format("0601")
	db.createTableIfNotExist(statsDBName, models.MarketPairStatistic{})

	db.saveMarketPairOriginData(token, originData)
	res := db.db.Table(statsDBName).Create(marketPairs)
	if res.Error != nil {
		db.logger.Warnf("Save %s market pairs error: [%s]", token, res.Error.Error())
	} else {
		db.logger.Infof("Save %s market pairs success, affected rows: %d", token, res.RowsAffected)
	}
}

func (db *RawDB) SaveTokenListingStatistics(originData string, tokenListings []*models.TokenListingStatistic) {
	statsDBName := "token_listing_statistics_" + time.Now().Format("0601")
	db.createTableIfNotExist(statsDBName, models.TokenListingStatistic{})

	db.saveTokenListingOriginData(originData)
	res := db.db.Table(statsDBName).Create(tokenListings)
	if res.Error != nil {
		db.logger.Warnf("Save token listings error: [%s]", res.Error)
	} else {
		db.logger.Infof("Save token listings success, affected rows: %d", res.RowsAffected)
	}
}

func (db *RawDB) SaveHoldingsStatistics(user, token, balance string) {
	stat := &models.HoldingsStatistic{
		Date:    time.Now().Format("060102"),
		User:    user,
		Token:   token,
		Balance: balance,
	}

	res := db.db.Save(stat)
	if res.Error != nil {
		db.logger.Warnf("Save holdings statistic error: [%s]", res.Error)
	} else {
		db.logger.Infof("Save holdings statistic success, affected rows: %d", res.RowsAffected)
	}
}

func (db *RawDB) SetLastTrackedBlock(block *types.Block) {
	db.updateExchanges()

	trackingDate := generateDate(block.BlockHeader.RawData.Timestamp)
	curTrackingDate := db.TrackingDate()
	if curTrackingDate == "" {
		db.setTrackingDate(trackingDate)
	} else if curTrackingDate != trackingDate {
		// 完成的那天交给 market-pair 深度统计（仍事件驱动）；
		// 五类统计由游标循环扫表完成，无需在此触发。
		db.statsCh <- curTrackingDate

		// Persist the rollover meta BEFORE flipping db.trackingDate. SaveTransactions
		// (called next in doTrackBlock) routes by db.trackingDate, so flipping before
		// the meta is durable would let new-day rows persist while tracking_date still
		// points at the old day — a crash there would re-track and duplicate on restart.
		// Retry transient failures; only a shutdown leaves trackingDate unflipped (this
		// block is then saved under the old day's table: a one-block misattribution at
		// worst, no duplicate, self-healing on the next rollover after restart).
		if db.persistRolloverMeta(trackingDate, int64(block.BlockHeader.RawData.Number)) {
			db.setTrackingDate(trackingDate)
		}
	}

	db.lastTrackedBlockNum = block.BlockHeader.RawData.Number
	db.lastTrackedBlockTime = block.BlockHeader.RawData.Timestamp
}

// persistTrackingMeta updates tracking_date and tracking_start_block_num in a
// single transaction so a crash can't leave them inconsistent (point 11).
func (db *RawDB) persistTrackingMeta(trackingDate string, startBlockNum int64) error {
	return db.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&models.Meta{}).Where(models.Meta{Key: models.TrackingDateKey}).
			Update("val", trackingDate).Error; err != nil {
			return err
		}
		return tx.Model(&models.Meta{}).Where(models.Meta{Key: models.TrackingStartBlockNumKey}).
			Update("val", strconv.FormatInt(startBlockNum, 10)).Error
	})
}

// persistRolloverMeta persists the new day's tracking meta, retrying transient
// failures every second. Returns true once durably written, or false if the DB
// is shutting down (quitCh closed). Callers must not advance db.trackingDate
// until this returns true.
func (db *RawDB) persistRolloverMeta(trackingDate string, blockNum int64) bool {
	for {
		if err := db.persistTrackingMeta(trackingDate, blockNum); err == nil {
			return true
		} else {
			db.logger.Errorf("persist tracking meta for %s failed, retrying: %v", trackingDate, err)
		}

		select {
		case <-db.quitCh:
			return false
		case <-time.After(time.Second):
		}
	}
}

func (db *RawDB) DoExchangeResourceStatistics(date string) error {
	db.logger.Infof("Start doing exchange resource statistics for %s", date)

	// Snapshot exchange addrs+names under RLock so the inner loop reads stable
	// values even if updateExchanges or AddOrOverrideExchange updates db.exchanges.
	exchangeNames := db.snapshotExchangeNames()
	addrs := make([]string, 0, len(exchangeNames))
	for addr := range exchangeNames {
		addrs = append(addrs, addr)
	}

	const batchSize = 200
	batch := make([]*models.ExchangeResourceStatistic, 0, batchSize)

	for _, addr := range addrs {
		fr, err := net.GetAccountFrozenResources(addr)
		if err != nil {
			db.logger.Warnf("Get frozen resource failed for [%s]: %s", addr, err.Error())
			continue
		}

		var internalBW, internalEN int64
		// Only inspect outgoing delegations if there is any — saves a
		// round-trip for the (common) case of zero outgoing delegation.
		if fr.DelegatedOutBandwidth > 0 || fr.DelegatedOutEnergy > 0 {
			toAccounts, terr := net.GetAccountDelegatedTo(addr)
			if terr != nil {
				db.logger.Warnf("Get delegated-to failed for [%s]: %s", addr, terr.Error())
				continue
			}
			selfName := exchangeNames[addr]
			var pairErr error
			for _, to := range toAccounts {
				toName, ok := exchangeNames[to]
				if !ok || toName != selfName {
					continue
				}
				time.Sleep(50 * time.Millisecond)
				bw, en, derr := net.GetDelegatedV2Amount(addr, to)
				if derr != nil {
					db.logger.Warnf("Get delegated v2 amount [%s]->[%s] failed: %s", addr, to, derr.Error())
					pairErr = derr
					break
				}
				internalBW += bw
				internalEN += en
			}
			if pairErr != nil {
				continue
			}
		}

		row := &models.ExchangeResourceStatistic{
			Date:    date,
			Address: addr,
			Name:    exchangeNames[addr],

			SelfBandwidth:                 fr.SelfBandwidth,
			DelegatedOutBandwidth:         fr.DelegatedOutBandwidth,
			AcquiredBandwidth:             fr.AcquiredBandwidth,
			InternalDelegatedOutBandwidth: internalBW,

			SelfEnergy:                 fr.SelfEnergy,
			DelegatedOutEnergy:         fr.DelegatedOutEnergy,
			AcquiredEnergy:             fr.AcquiredEnergy,
			InternalDelegatedOutEnergy: internalEN,
		}
		row.Bandwidth = row.SelfBandwidth + row.DelegatedOutBandwidth + row.AcquiredBandwidth - row.InternalDelegatedOutBandwidth
		row.Energy = row.SelfEnergy + row.DelegatedOutEnergy + row.AcquiredEnergy - row.InternalDelegatedOutEnergy

		batch = append(batch, row)
		if len(batch) >= batchSize {
			db.db.Create(&batch)
			batch = batch[:0]
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(batch) > 0 {
		db.db.Create(&batch)
	}

	db.logger.Infof("Finish exchange resource statistics for %s", date)
	return nil
}

func (db *RawDB) DoUSDTSupplyStatistics() error {
	db.logger.Infof("Start doing USDT supply statistics")

	USDTSupply, err := net.GetUSDTSupply()
	if err != nil {
		db.logger.Errorf("Get USDT supply error: [%s]", err.Error())
		return err
	}

	res := db.db.Create(USDTSupply)
	if res.Error != nil {
		db.logger.Warnf("Save USDT supply error: [%s]", res.Error)
	} else {
		db.logger.Infof("Save USDT supply success, affected rows: %d", res.RowsAffected)
	}

	db.logger.Infof("Finish doing USDT supply statistics")

	return nil
}

func (db *RawDB) DoTronLinkWeeklyStatistics(date time.Time, override bool) {
	db.statsLock.Lock()
	defer db.statsLock.Unlock()

	endDay := date.Format("20060102")

	weeklyUsersFile, err := os.Open(fmt.Sprintf("/data/tronlink/week%s.txt", endDay))
	if err != nil {
		db.logger.Info("Weekly file has`t been created yet")
		return
	}
	defer weeklyUsersFile.Close()

	statsResultFilePath := fmt.Sprintf("/data/tronlink/week%s_stats.txt", endDay)
	if _, err := os.Stat(statsResultFilePath); err == nil && !override {
		return
	}

	statsResultFile, err := os.Create(statsResultFilePath)
	if err != nil {
		db.logger.Errorf("Create stats file error: [%s]", err.Error())
		return
	}
	defer statsResultFile.Close()

	scanner := bufio.NewScanner(weeklyUsersFile)

	db.logger.Info("Start count TronLink user fee for week " + endDay)

	startDay := date.AddDate(0, 0, -7)
	db.logger.Infof("Start Day: %s", startDay.Format("2006-01-02"))

	lineCount := 0
	users := make(map[string]bool)
	for scanner.Scan() {
		users[scanner.Text()] = true
		lineCount += 1
	}
	db.logger.Infof("Total users: %d, read [%d] lines from file", len(users), lineCount)

	var (
		totalFee       int64
		totalEnergy    int64
		withdrawFee    int64
		withdrawEnergy int64
		collectFee     int64
		collectEnergy  int64
		chargeFee      int64
		chargeEnergy   int64
	)
	for i := 0; i < 7; i++ {
		queryDate := startDay.AddDate(0, 0, i).Format("060102")
		db.logger.Infof("Start querying transactions for date: %s", queryDate)

		txCount := 0
		if err := db.TraverseTransactions(queryDate, 500, func(tx *models.Transaction) {
			user := tx.OwnerAddr
			if _, ok := users[user]; !ok {
				return
			}

			if db.IsExchange(user) {
				withdrawFee += tx.Fee
				withdrawEnergy += tx.EnergyTotal
			} else if _, ok := db.isCharger(user); ok {
				collectFee += tx.Fee
				collectEnergy += tx.EnergyTotal
			} else if _, ok := db.isCharger(tx.ToAddr); ok {
				chargeFee += tx.Fee
				chargeEnergy += tx.EnergyTotal
			} else {
				totalFee += tx.Fee
				totalEnergy += tx.EnergyTotal
			}
			txCount++

			if txCount%1_000_000 == 0 {
				db.logger.Infof("Queried rows: %d", txCount)
			}
		}); err != nil {
			db.logger.Errorf("traverse transactions %s: %v", queryDate, err)
		}
		db.logger.Infof("Total fee: %d, total energy: %d", totalFee, totalEnergy)
		db.logger.Infof("Withdraw fee: %d, withdraw energy: %d", withdrawFee, withdrawEnergy)
		db.logger.Infof("Collect fee: %d, collect energy: %d", collectFee, collectEnergy)
		db.logger.Infof("Charge fee: %d, charge energy: %d", chargeFee, chargeEnergy)
	}

	statsResultFile.WriteString(strconv.FormatInt(totalFee, 10) + "\n")
	statsResultFile.WriteString(strconv.FormatInt(totalEnergy, 10) + "\n")
	statsResultFile.WriteString(strconv.FormatInt(withdrawFee, 10) + "\n")
	statsResultFile.WriteString(strconv.FormatInt(withdrawEnergy, 10) + "\n")
	statsResultFile.WriteString(strconv.FormatInt(collectFee, 10) + "\n")
	statsResultFile.WriteString(strconv.FormatInt(collectEnergy, 10) + "\n")
	statsResultFile.WriteString(strconv.FormatInt(chargeFee, 10) + "\n")
	statsResultFile.WriteString(strconv.FormatInt(chargeEnergy, 10) + "\n")

	slackMessage := "TronLink Weekly Fee Statistics\n"
	slackMessage += fmt.Sprintf("> Total Fee: `%s`, total energy: `%s`\n", humanize.Comma(totalFee), humanize.Comma(totalEnergy))
	slackMessage += fmt.Sprintf("> Withdraw Fee: `%s`, withdraw energy: `%s`\n", humanize.Comma(withdrawFee), humanize.Comma(withdrawEnergy))
	slackMessage += fmt.Sprintf("> Collect Energy: `%s`, collect energy: `%s`\n", humanize.Comma(collectFee), humanize.Comma(collectEnergy))
	slackMessage += fmt.Sprintf("> Charge Fee: `%s`, charge energy: `%s`\n", humanize.Comma(chargeFee), humanize.Comma(chargeEnergy))
	net.ReportTronlinkStatsToSlack(slackMessage)
}

// DoExchangeStatisticsDiff runs both the previous and current classification
// rules for DoExchangeStatistics over the given date range, accumulates the
// totals across all dates, and logs a single aggregated delta per exchange
// sorted by new-rule total fee (charge + collect + withdraw) descending.
// It does NOT touch the database, so it is safe to run locally to quantify
// the impact of the rule change introduced in d43b114.
func (db *RawDB) DoExchangeStatisticsDiff(dates []string) {
	if len(dates) == 0 {
		return
	}

	rangeLabel := dates[0]
	if len(dates) > 1 {
		rangeLabel = fmt.Sprintf("%s..%s", dates[0], dates[len(dates)-1])
	}
	db.logger.Infof("Start diff exchange statistics for [%s] (%d day(s))", rangeLabel, len(dates))

	oldStats := make(map[string]*models.ExchangeStatistic)
	newStats := make(map[string]*models.ExchangeStatistic)
	get := func(m map[string]*models.ExchangeStatistic, exchange string) *models.ExchangeStatistic {
		if _, ok := m[exchange]; !ok {
			m[exchange] = models.NewExchangeStatistic(rangeLabel, exchange, "_")
		}
		return m[exchange]
	}

	for _, date := range dates {
		if err := db.TraverseTransactions(date, 500, func(tx *models.Transaction) {
			if _, ok := db.validTokens[tx.Name]; !ok ||
				len(tx.FromAddr) == 0 || len(tx.ToAddr) == 0 {
				return
			}

			from := tx.FromAddr
			to := tx.ToAddr
			smallAmount := tx.Amount.Length() < 6

			// ---- previous rule: top-level small-amount filter, no CollectFee branch ----
			if !smallAmount {
				if db.IsExchange(from) {
					get(oldStats, db.GetExchange(from).Name).AddWithdraw(tx)
				} else if _, fromIsCharger := db.isCharger(from); fromIsCharger && db.IsExchange(to) {
					get(oldStats, db.GetExchange(to).Name).AddCollect(tx)
				} else if chargerExchange, toIsCharger := db.isCharger(to); toIsCharger {
					get(oldStats, chargerExchange).AddCharge(tx)
				}
			}

			// ---- current rule: keep small-amount txs, split exchange->own-charger into ActivationFee ----
			chargerExchange, toIsCharger := db.isCharger(to)
			if db.IsExchange(from) {
				exchange := db.GetExchange(from).Name

				if !toIsCharger || chargerExchange != exchange {
					get(newStats, exchange).AddWithdraw(tx)
					return
				}
			}

			if _, fromIsCharger := db.isCharger(from); fromIsCharger && db.IsExchange(to) {
				get(newStats, db.GetExchange(to).Name).AddCollect(tx)
				return
			}

			if toIsCharger {
				if smallAmount {
					if (tx.Type == 0 || tx.Type == 1) && tx.Fee >= 1e6 {
						stat := get(newStats, chargerExchange)
						stat.TotalFee += tx.Fee
						stat.ActivationTxCount++
						stat.ActivationFee += tx.Fee
					}
					return
				}

				get(newStats, chargerExchange).AddCharge(tx)
			}
		}); err != nil {
			db.logger.Errorf("traverse transactions %s: %v", date, err)
		}
	}

	exchanges := make(map[string]struct{})
	for k := range oldStats {
		exchanges[k] = struct{}{}
	}
	for k := range newStats {
		exchanges[k] = struct{}{}
	}

	type row struct {
		exchange    string
		oldAgg      *models.ExchangeStatistic
		newAgg      *models.ExchangeStatistic
		newTotalFee int64
		wTx, wFee   int64
		cTx, cFee   int64
		aTx, aFee   int64
	}

	empty := func(ex string) *models.ExchangeStatistic {
		return models.NewExchangeStatistic(rangeLabel, ex, "_")
	}

	rows := make([]row, 0, len(exchanges))
	var totWTx, totWFee, totCTx, totCFee, totATx, totAFee int64
	for exchange := range exchanges {
		oldAgg := empty(exchange)
		newAgg := empty(exchange)
		if v, ok := oldStats[exchange]; ok {
			oldAgg = v
		}
		if v, ok := newStats[exchange]; ok {
			newAgg = v
		}

		wTx := newAgg.WithdrawTxCount - oldAgg.WithdrawTxCount
		wFee := newAgg.WithdrawFee - oldAgg.WithdrawFee
		cTx := newAgg.CollectTxCount - oldAgg.CollectTxCount
		cFee := newAgg.CollectFee - oldAgg.CollectFee
		aTx := newAgg.ActivationTxCount - oldAgg.ActivationTxCount
		aFee := newAgg.ActivationFee - oldAgg.ActivationFee

		if wTx == 0 && wFee == 0 && cTx == 0 && cFee == 0 && aTx == 0 && aFee == 0 {
			continue
		}

		totWTx += wTx
		totWFee += wFee
		totCTx += cTx
		totCFee += cFee
		totATx += aTx
		totAFee += aFee

		rows = append(rows, row{
			exchange:    exchange,
			oldAgg:      oldAgg,
			newAgg:      newAgg,
			newTotalFee: newAgg.ChargeFee + newAgg.CollectFee + newAgg.WithdrawFee + newAgg.ActivationFee,
			wTx:         wTx,
			wFee:        wFee,
			cTx:         cTx,
			cFee:        cFee,
			aTx:         aTx,
			aFee:        aFee,
		})
	}

	sort.Slice(rows, func(i, j int) bool {
		return rows[i].newTotalFee > rows[j].newTotalFee
	})

	db.logger.Infof("Exchange statistics diff for [%s] (new - old), sorted by new total fee desc:", rangeLabel)
	for _, r := range rows {
		db.logger.Infof(
			"  [%s] total_fee %s | withdraw_tx %s->%s (%+d), withdraw_fee %s->%s (%+d), collect_tx %s->%s (%+d), collect_fee %s->%s (%+d), activation_tx %s->%s (%+d), activation_fee %s->%s (%+d)",
			r.exchange,
			humanize.Comma(r.newTotalFee),
			humanize.Comma(r.oldAgg.WithdrawTxCount), humanize.Comma(r.newAgg.WithdrawTxCount), r.wTx,
			humanize.Comma(r.oldAgg.WithdrawFee), humanize.Comma(r.newAgg.WithdrawFee), r.wFee,
			humanize.Comma(r.oldAgg.CollectTxCount), humanize.Comma(r.newAgg.CollectTxCount), r.cTx,
			humanize.Comma(r.oldAgg.CollectFee), humanize.Comma(r.newAgg.CollectFee), r.cFee,
			humanize.Comma(r.oldAgg.ActivationTxCount), humanize.Comma(r.newAgg.ActivationTxCount), r.aTx,
			humanize.Comma(r.oldAgg.ActivationFee), humanize.Comma(r.newAgg.ActivationFee), r.aFee,
		)
	}

	db.logger.Infof(
		"Total diff for [%s]: withdraw_tx %+d, withdraw_fee %+d, collect_tx %+d, collect_fee %+d, activation_tx %+d, activation_fee %+d",
		rangeLabel, totWTx, totWFee, totCTx, totCFee, totATx, totAFee,
	)
}

func (db *RawDB) ManualCountForDate(date string) {
	db.logger.Infof("Start manual count for date [%s]", date)

	db.countForDate(date, true)

	db.logger.Infof("Finish manual count for date [%s]", date)
}

func setExchangeStatsMap(stats map[string]map[string]*models.ExchangeStatistic, date, exchange, token string) {
	if _, ok := stats[exchange]; !ok {
		stats[exchange] = make(map[string]*models.ExchangeStatistic)
		stats[exchange]["_"] =
			models.NewExchangeStatistic(date, exchange, "_")
	}

	if _, ok := stats[exchange][token]; !ok {
		stats[exchange][token] =
			models.NewExchangeStatistic(date, exchange, token)
	}
}

func (db *RawDB) isCharger(address string) (string, bool) {
	return db.chargerStore.Lookup(address)
}

// IsChargerExchange reports the exchange name of a non-fake charger. Thin
// wrapper over the store's Lookup for the api package (replaces GetChargers).
func (db *RawDB) IsChargerExchange(address string) (string, bool) {
	return db.chargerStore.Lookup(address)
}

func (db *RawDB) saveMarketPairOriginData(token, data string) {
	date := time.Now().Format("060102")
	hour := time.Now().Format("1504")
	filePath := fmt.Sprintf("/data/market_pairs/%s/%s/", token, date)
	err := os.MkdirAll(filePath, os.ModePerm)
	if err != nil {
		db.logger.Errorf("Create directory error: [%s]", err.Error())
		return
	}

	dataFile, err := os.Create(filePath + hour + ".json")
	if err != nil {
		db.logger.Errorf("Create data file error: [%s]", err.Error())
		return
	}
	defer dataFile.Close()

	dataFile.WriteString(data)
}

func (db *RawDB) saveTokenListingOriginData(data string) {
	date := time.Now().Format("060102")
	hour := time.Now().Format("1504")
	filePath := fmt.Sprintf("/data/token_listings/%s/", date)
	err := os.MkdirAll(filePath, os.ModePerm)
	if err != nil {
		db.logger.Errorf("Create directory error: [%s]", err.Error())
		return
	}

	dataFile, err := os.Create(filePath + hour + ".json")
	if err != nil {
		db.logger.Errorf("Create data file error: [%s]", err.Error())
		return
	}
	defer dataFile.Close()

	dataFile.WriteString(data)
}

func (db *RawDB) marketPairDepthStatisticsLoop() {
	isAllHistoryDone := false
	for {
		select {
		case <-db.quitCh:
			db.logger.Info("market pair depth statistics loop ended")
			db.loopWG.Done()
			return
		case date := <-db.statsCh:
			yesterday, _ := time.Parse("060102", date)
			db.doMarketPairDepthStatistics(yesterday)
		default:
			if !isAllHistoryDone {
				tables, err := db.db.Migrator().GetTables()
				if err != nil {
					db.logger.Warnf("Failed to get tables: %v", err)
					isAllHistoryDone = true
					continue
				}

				db.logger.Info("Start doing market pair depth statistics for history")
				for _, table := range tables {
					if strings.Contains(table, "market_pair_statistics_") {
						month := strings.Split(table, "_")[3]
						date, _ := time.Parse("0601", month)

						for date.Format("0601") == month && date.Before(time.Now().Truncate(24*time.Hour)) {
							db.doMarketPairDepthStatistics(date)
							date = date.AddDate(0, 0, 1)
						}
					}
				}

				isAllHistoryDone = true
				db.logger.Info("Finish doing market pair depth statistics for history")
			}

			time.Sleep(1 * time.Second)
		}
	}
}

func (db *RawDB) doMarketPairDepthStatistics(day time.Time) {
	table := "market_pair_statistics_" + day.Format("0601")

	stat := &models.MarketPairStatistic{}
	dailyKey := generateMarketPairDepthDailyKey(day)
	res := db.db.Table(table).Where("datetime = ?", dailyKey).First(stat)

	if errors.Is(res.Error, gorm.ErrRecordNotFound) {
		var depthStats []*models.MarketPairStatistic
		db.db.Table(table).
			Select("token", "exchange_name", "pair",
				"AVG(depth_usd_positive_two) AS depth_usd_positive_two",
				"AVG(depth_usd_negative_two) AS depth_usd_negative_two").
			Where("datetime LIKE ? AND percent > 0", day.Format("02")+"%").
			Group("token, exchange_name, pair").
			Find(&depthStats)

		for _, depthStat := range depthStats {
			depthStat.Datetime = dailyKey
			db.db.Table(table).Create(depthStat)
		}

		db.logger.Infof("Finish market pair depth statistics for date [%s], affected rows: %d", day.Format("060102"), len(depthStats))
	}
}

func (db *RawDB) cacheFlushLoop() {
	loopCtx, cancelLoop := context.WithCancel(context.Background())
	defer cancelLoop()
	go func() {
		select {
		case <-db.quitCh:
			cancelLoop()
		case <-loopCtx.Done():
		}
	}()

	for {
		select {
		case <-db.quitCh:
			db.logger.Info("cache flush loop ended")
			db.loopWG.Done()
			return
		default:
			trackingDate, errT := time.Parse("060102", db.TrackingDate())
			flushedDate, errF := time.Parse("060102", db.flushedDate)
			if errT == nil && errF == nil && trackingDate.Sub(flushedDate).Hours() > 24 {
				dateToFlush := flushedDate.AddDate(0, 0, 1).Format("060102")
				if err := db.flushDailyStats(dateToFlush); err != nil {
					db.logger.Errorf("flush daily stats for %s failed, will retry: %v", dateToFlush, err)
					net.ReportWarningToSlack(fmt.Sprintf("flush %s failed: %v", dateToFlush, err), true)
				} else if err := db.db.Model(&models.Meta{}).Where(models.Meta{Key: models.FlushedDateKey}).
					Update("val", dateToFlush).Error; err != nil {
					// Flush succeeded but persisting the cursor failed; do NOT advance the
					// in-memory cursor, so the next tick retries (flushDailyStats is idempotent).
					db.logger.Errorf("persist flushed_date %s failed, will retry: %v", dateToFlush, err)
				} else {
					db.flushedDate = dateToFlush
					flushedDay, errD := time.Parse("060102", dateToFlush)
					latestTracking, errLT := time.Parse("060102", db.TrackingDate())
					if errD == nil && errLT == nil && shouldRunRollingExchangeRefresh(latestTracking, flushedDay) {
						if err := db.RefreshRecentExchangeStatistics(loopCtx, dateToFlush); err != nil {
							if errors.Is(err, context.Canceled) {
								db.logger.Warnf("rolling exchange stats refresh from %s interrupted by shutdown", dateToFlush)
							} else {
								db.logger.Errorf("rolling exchange stats refresh from %s failed: %v", dateToFlush, err)
								net.ReportWarningToSlack(fmt.Sprintf("rolling exchange stats refresh from %s failed: %v", dateToFlush, err), true)
							}
						}
					}
				}
			}
			select {
			case <-db.quitCh:
			case <-time.After(1 * time.Second):
			}
		}
	}
}

func (db *RawDB) countLoop() {
	for {
		select {
		case <-db.quitCh:
			db.logger.Info("count loop ended")
			db.loopWG.Done()
			return
		default:
			trackingDate, _ := time.Parse("060102", db.TrackingDate())
			countedDate, _ := time.Parse("060102", db.countedDate)

			if trackingDate.Sub(countedDate).Hours() > 24 {
				dateToCount := countedDate.AddDate(0, 0, 1).Format("060102")
				db.countForDate(dateToCount, false)
				db.countedDate = dateToCount

				if nextStart, ok := nextCountableWeekStart(db.countedWeek, db.countedDate); ok {
					db.countedWeek = db.countForWeek(nextStart)
				}
			}

			time.Sleep(1 * time.Second)
		}
	}
}

func (db *RawDB) countForDate(date string, isManual bool) {
	db.logger.Infof("Start counting Transactions for date [%s]", date)

	var (
		txCount              = int64(0)
		results              = make([]*models.Transaction, 0)
		TRXStats             = make(map[string]*models.FungibleTokenStatistic)
		USDTStats            = make(map[string]*models.FungibleTokenStatistic)
		USDTStorageStat      = &models.USDTStorageStatistic{}
		ExchangeSpecialStats = make(map[string]*models.ExchangeStatistic)
	)

	TRXStats["1e0"] = models.NewFungibleTokenStatistic(date, "TRX", "1e0", nil)
	USDTStats["1e0"] = models.NewFungibleTokenStatistic(date, "USDT", "1e0", nil)

	result := db.db.Table("transactions_"+date).
		Where("type = ? OR name = ?", 1, USDT).
		FindInBatches(&results, 500, func(tx *gorm.DB, _ int) error {
			for _, result := range results {
				if len(result.ToAddr) == 0 || result.Result != 1 {
					continue
				}

				typeName := fmt.Sprintf("1e%d", len(result.Amount.String()))
				if result.Type == 1 {
					TRXStats["1e0"].Add(result)

					if _, ok := TRXStats[typeName]; !ok {
						TRXStats[typeName] = models.NewFungibleTokenStatistic(date, "TRX", typeName, result)
					} else {
						TRXStats[typeName].Add(result)
					}
				} else {
					USDTStats["1e0"].Add(result)

					if _, ok := USDTStats[typeName]; !ok {
						USDTStats[typeName] = models.NewFungibleTokenStatistic(date, "USDT", typeName, result)
					} else {
						USDTStats[typeName].Add(result)
					}

					if result.Method == "a9059cbb" || result.Method == "23b872dd" {
						USDTStorageStat.Add(result)
					}
				}

				from := result.FromAddr
				to := result.ToAddr

				if chargerExchange, ok := db.isCharger(to); ok && db.IsExchange(from) {
					exchange := db.GetExchange(from)
					if _, ok = ExchangeSpecialStats[exchange.Name]; !ok {
						ExchangeSpecialStats[exchange.Name] =
							models.NewExchangeStatistic(date, chargerExchange, "Special")

						ExchangeSpecialStats[exchange.Name].AddWithdraw(result)
					}
				}

			}
			txCount += tx.RowsAffected

			if txCount%500_000 == 0 {
				db.logger.Infof("Counting Transactions for date [%s], current counted txs [%d]", date, txCount)
			}

			return nil
		})

	deleteResult := db.db.Delete(&models.FungibleTokenStatistic{}, "date = ?", date)
	if deleteResult.Error != nil {
		db.logger.Errorf("Error deleting old FungibleTokenStatistic for date [%s]: %v", date, deleteResult.Error)
	} else if deleteResult.RowsAffected > 0 {
		db.logger.Infof("Deleted old FungibleTokenStatistic for date [%s], affected rows: %d", date, deleteResult.RowsAffected)
	}

	for _, stats := range TRXStats {
		db.db.Create(stats)
	}

	for _, stats := range USDTStats {
		db.db.Create(stats)
	}

	deleteResult = db.db.Delete(&models.USDTStorageStatistic{}, "date = ?", date)
	if deleteResult.Error != nil {
		db.logger.Errorf("Error deleting old USDTStorageStatistic for date [%s]: %v", date, deleteResult.Error)
	} else if deleteResult.RowsAffected > 0 {
		db.logger.Infof("Deleted old USDTStorageStatistic for date [%s], affected rows: %d", date, deleteResult.RowsAffected)
	}

	USDTStorageStat.Date = date
	db.db.Create(USDTStorageStat)

	func() {
		db.exchangeStatsMu.Lock()
		defer db.exchangeStatsMu.Unlock()
		deleteResult = db.db.Delete(&models.ExchangeStatistic{}, "date = ? and token = ?", date, "Special")
		if deleteResult.Error != nil {
			db.logger.Errorf("Error deleting old ExchangeSpecialStatistic for date [%s]: %v", date, deleteResult.Error)
		} else if deleteResult.RowsAffected > 0 {
			db.logger.Infof("Deleted old ExchangeSpecialStatistic for date [%s], affected rows: %d", date, deleteResult.RowsAffected)
		}

		for _, stats := range ExchangeSpecialStats {
			if err := db.db.Create(stats).Error; err != nil {
				db.logger.Errorf("Error creating ExchangeSpecialStatistic for date [%s]: %v", date, err)
			}
		}
	}()

	if !isManual {
		db.db.Model(&models.Meta{}).Where(models.Meta{Key: models.CountedDateKey}).Update("val", date)
	}

	db.logger.Infof("Finish counting Transactions for date [%s], counted txs [%d]", date, result.RowsAffected)
}

func (db *RawDB) countForWeek(startDate string) string {
	week := generateWeek(startDate)
	weekDates := weekDatesForStart(startDate)
	if len(weekDates) == 0 {
		db.logger.Errorf("Invalid counted_week start date [%s], skipping weekly count", startDate)
		return startDate
	}
	for _, d := range weekDates {
		if !db.HasTransactionsTable(context.Background(), d) {
			db.logger.Warnf("Skipping weekly count for week [%s]: table transactions_%s does not exist", week, d)
			return startDate
		}
	}

	db.logger.Infof("Start counting Transactions for week [%s], start date [%s]", week, startDate)

	var (
		txCount   = int64(0)
		results   = make([]*models.Transaction, 0)
		TRXStats  = make(map[string]*models.FungibleTokenStatistic)
		USDTStats = make(map[string]*models.FungibleTokenStatistic)
	)

	TRXStats["1e0"] = models.NewFungibleTokenStatistic(week, "TRX", "1e0", nil)
	USDTStats["1e0"] = models.NewFungibleTokenStatistic(week, "USDT", "1e0", nil)

	for _, countingDate := range weekDates {
		result := db.db.Table("transactions_"+countingDate).
			Where("type = ? OR name = ?", 1, USDT).
			FindInBatches(&results, 100, func(tx *gorm.DB, _ int) error {
				for _, result := range results {
					if len(result.ToAddr) == 0 || result.Result != 1 {
						continue
					}

					typeName := fmt.Sprintf("1e%d", len(result.Amount.String()))
					if result.Type == 1 {
						TRXStats["1e0"].Add(result)

						if _, ok := TRXStats[typeName]; !ok {
							TRXStats[typeName] = models.NewFungibleTokenStatistic(week, "TRX", typeName, result)
						} else {
							TRXStats[typeName].Add(result)
						}
					} else {
						USDTStats["1e0"].Add(result)

						if _, ok := USDTStats[typeName]; !ok {
							USDTStats[typeName] = models.NewFungibleTokenStatistic(week, "USDT", typeName, result)
						} else {
							USDTStats[typeName].Add(result)
						}
					}
				}
				txCount += tx.RowsAffected

				if txCount%500_000 == 0 {
					db.logger.Infof("Counting Transactions for week [%s], current counting date [%s], counted txs [%d]", week, countingDate, txCount)
				}

				return nil
			})

		if result.Error != nil {
			db.logger.Errorf("Counting Transactions for week [%s] on [%s], error [%v]; aborting without advancing cursor", week, countingDate, result.Error)
			return startDate
		}
	}

	lastDate, _ := time.Parse("060102", weekDates[len(weekDates)-1])
	nextWeekStart := lastDate.AddDate(0, 0, 1).Format("060102")

	if err := db.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Delete(&models.FungibleTokenStatistic{}, "date = ?", week).Error; err != nil {
			return err
		}
		for _, stats := range TRXStats {
			if err := tx.Create(stats).Error; err != nil {
				return err
			}
		}
		for _, stats := range USDTStats {
			if err := tx.Create(stats).Error; err != nil {
				return err
			}
		}
		return tx.Model(&models.Meta{}).Where(models.Meta{Key: models.CountedWeekKey}).Update("val", nextWeekStart).Error
	}); err != nil {
		db.logger.Errorf("Persist weekly statistics for week [%s] failed: %v", week, err)
		return startDate
	}

	db.logger.Infof("Finish counting Transactions for week [%s], total counted txs [%d], next_week=[%s]", week, txCount, nextWeekStart)
	return nextWeekStart
}

// reconcileCountedWeek heals a future-drifted meta.counted_week cursor (for
// example when past bugs advanced counted_week past counted_date) back to the
// Monday following the last fully counted Sunday.
func (db *RawDB) reconcileCountedWeek() {
	clamped, changed := clampFutureCountedWeek(db.countedWeek, db.countedDate)
	if !changed {
		return
	}
	db.logger.Warnf("Clamping future-drifted counted_week [%s -> %s] (counted_date=%s)",
		db.countedWeek, clamped, db.countedDate)
	db.countedWeek = clamped
	if db.db != nil {
		if err := db.db.Model(&models.Meta{}).Where(models.Meta{Key: models.CountedWeekKey}).Update("val", clamped).Error; err != nil {
			db.logger.Errorf("Failed to persist clamped counted_week [%s]: %v", clamped, err)
		}
	}
}

// weekDatesForStart returns all YYMMDD dates in the ISO week starting at startDate.
func weekDatesForStart(startDate string) []string {
	ts, err := time.Parse("060102", startDate)
	if err != nil || len(startDate) != 6 {
		return nil
	}
	week := generateWeek(startDate)
	dates := make([]string, 0, 7)
	for cur := ts; generateWeek(cur.Format("060102")) == week; cur = cur.AddDate(0, 0, 1) {
		dates = append(dates, cur.Format("060102"))
		if len(dates) > 7 {
			break
		}
	}
	return dates
}

// nextMondayAfterCompletedWeek returns the Monday immediately after the last
// completed ISO week (ending on Sunday <= countedDate).
func nextMondayAfterCompletedWeek(countedDate string) (string, bool) {
	cd, err := time.Parse("060102", countedDate)
	if err != nil || len(countedDate) != 6 {
		return "", false
	}
	if cd.Weekday() == time.Sunday {
		return cd.AddDate(0, 0, 1).Format("060102"), true
	}
	// Days elapsed since this week's Monday (Mon=0, Tue=1, ..., Sat=5).
	daysSinceMon := int(cd.Weekday() - time.Monday)
	return cd.AddDate(0, 0, -daysSinceMon).Format("060102"), true
}

// clampFutureCountedWeek clamps countedWeek back to the Monday of the current
// in-progress week whenever countedWeek has drifted into a future week.
func clampFutureCountedWeek(countedWeek, countedDate string) (string, bool) {
	expectedNext, ok := nextMondayAfterCompletedWeek(countedDate)
	if !ok {
		return countedWeek, false
	}
	if _, err := time.Parse("060102", countedWeek); err != nil || len(countedWeek) != 6 {
		return expectedNext, true
	}
	if countedWeek > expectedNext {
		return expectedNext, true
	}
	return countedWeek, false
}

// nextCountableWeekStart reports whether the ISO week starting at countedWeek
// has fully completed (its Sunday <= countedDate) and is ready for countForWeek.
func nextCountableWeekStart(countedWeek, countedDate string) (string, bool) {
	dates := weekDatesForStart(countedWeek)
	if len(dates) == 0 {
		return "", false
	}
	if _, err := time.Parse("060102", countedDate); err != nil || len(countedDate) != 6 {
		return "", false
	}
	weekEnd := dates[len(dates)-1]
	if weekEnd <= countedDate {
		return countedWeek, true
	}
	return "", false
}

// createTableIfNotExist migrates the table if not already done this process and
// returns true when it ran the migration this call (i.e. first touch), so the
// caller can attach extra indexes exactly once.
func (db *RawDB) createTableIfNotExist(tableName string, model interface{}) bool {
	db.tableLock.Lock()
	defer db.tableLock.Unlock()

	if ok, _ := db.isTableMigrated[tableName]; !ok {
		err := db.db.Table(tableName).AutoMigrate(&model)
		if err != nil {
			panic(err)
		}

		db.isTableMigrated[tableName] = true
		return true
	}
	return false
}

// createTxTableIfNotExist creates a compact daily transactions_YYMMDD table
// when it does not yet exist, preserving column names and collation without
// running GORM AutoMigrate against legacy tables.
func (db *RawDB) createTxTableIfNotExist(tableName string) bool {
	db.tableLock.Lock()
	defer db.tableLock.Unlock()

	if ok, _ := db.isTableMigrated[tableName]; ok {
		return false
	}
	if !db.db.Migrator().HasTable(tableName) {
		if err := db.db.Exec(CompactTransactionsTableSQL(tableName)).Error; err != nil {
			panic(err)
		}
	}
	db.isTableMigrated[tableName] = true
	return true
}

// ensureIndex creates indexName on (cols) for tableName if missing.
// cols is a raw column list, e.g. "fee, address".
func (db *RawDB) ensureIndex(tableName, indexName, cols string) {
	var n int64
	if err := db.db.Raw(
		"SELECT COUNT(*) FROM information_schema.statistics "+
			"WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?",
		tableName, indexName,
	).Scan(&n).Error; err != nil {
		db.logger.Errorf("Check index %s on %s: %v", indexName, tableName, err)
		return
	}
	if n > 0 {
		return
	}
	sql := fmt.Sprintf("CREATE INDEX `%s` ON `%s` (%s)", indexName, tableName, cols)
	if err := db.db.Exec(sql).Error; err != nil {
		db.logger.Errorf("Create index %s on %s: %v", indexName, tableName, err)
		return
	}
	db.logger.Infof("Created index %s on %s", indexName, tableName)
}

// txAmountExpr converts the varchar amount to a sortable unsigned value. Real tx
// tables hold dirty amounts: "<nil>" (an unset BigInt serialized by big.Int) and
// token amounts wider than uint64. The guard maps those (plus empty) to 0 so the
// functional index never hits "Data truncated for functional index" (err 3751) on
// build or on insert; delegate amounts are clean <=14-digit integers, so their
// order stays exact. REGEXP can't be used here (charset error 3995 inside a
// functional index), hence the length/equality guard. Used VERBATIM in both the
// index and the ORDER BY so the optimizer serves the sort straight from the index.
const txAmountExpr = "CAST(IF(amount='<nil>' OR amount='' OR LENGTH(amount)>19, '0', amount) AS UNSIGNED)"

// idx_type_amount_num is a composite (type, txAmountExpr) functional index that
// lets per-type "ORDER BY amount DESC LIMIT n" queries (top_delegate) run as an
// index scan instead of a full-table scan + filesort. gorm struct tags can't
// express functional indexes, so it's created via ensureIndex.
const (
	txAmountIndexName = "idx_type_amount_num"
	txAmountIndexCols = "type, (" + txAmountExpr + ")"
	// txIndexRetainDays is the rolling window kept indexed by reconcileTxIndexes;
	// top_delegate is only ever queried for recent dates.
	txIndexRetainDays = 30
)

// EnsureDelegateAmountIndex adds idx_type_amount_num to one day's transactions
// table when the table exists. Idempotent.
func (db *RawDB) EnsureDelegateAmountIndex(date string) {
	table := "transactions_" + date
	if db.db.Migrator().HasTable(table) {
		db.ensureIndex(table, txAmountIndexName, txAmountIndexCols)
	}
}

// BackfillDelegateAmountIndexes ensures idx_type_amount_num on the most recent
// `days` daily transactions tables (today back through days-1). Safe to re-run;
// missing days are skipped.
func (db *RawDB) BackfillDelegateAmountIndexes(days int) {
	for i := 0; i < days; i++ {
		db.EnsureDelegateAmountIndex(time.Now().AddDate(0, 0, -i).Format("060102"))
	}
}

// reconcileTxIndexes is the unified daily transactions-table index maintenance,
// run from flushDailyStats. It (1) drops the retired per-table method index
// everywhere, and (2) keeps idx_type_amount_num as a rolling window: present on
// the most recent retainDays tables, dropped from older ones. Idempotent; every
// DDL is guarded and non-fatal. The first run after deploy does the historical
// cleanup; steady state only drops the single table that ages out each day.
func (db *RawDB) reconcileTxIndexes(retainDays int) {
	db.dropTxMethodIndexes()
	db.rollDelegateAmountIndexes(time.Now().AddDate(0, 0, -retainDays).Format("060102"))
}

// dropTxMethodIndexes drops every index on the `method` column of any
// transactions_* table. The column is no longer queried via SQL, so the index is
// dead weight.
func (db *RawDB) dropTxMethodIndexes() {
	// CONCAT into one column so a plain []string scan is reliable (a multi-column
	// scan into a struct trips on information_schema's upper-cased column names).
	// '|' is safe: table/index identifiers are only [a-z0-9_].
	var pairs []string
	if err := db.db.Raw(
		"SELECT DISTINCT CONCAT(table_name, '|', index_name) FROM information_schema.statistics " +
			"WHERE table_schema = DATABASE() AND table_name LIKE 'transactions\\_%' AND column_name = 'method'",
	).Scan(&pairs).Error; err != nil {
		db.logger.Errorf("list method indexes: %v", err)
		return
	}
	for _, p := range pairs {
		if i := strings.IndexByte(p, '|'); i > 0 {
			db.dropIndex(p[:i], p[i+1:])
		}
	}
}

func shouldDropDelegateAmountIndex(suffix, cutoff string, finalized bool) bool {
	return suffix < cutoff || finalized
}

// rollDelegateAmountIndexes keeps idx_type_amount_num only on transactions tables
// whose YYMMDD suffix is >= cutoff AND not yet projected into resource_transactions:
// it drops the index from older or finalized tables, and creates it on unfinalized
// in-window tables that lack it (self-heal; new tables get it via SaveTransactions).
func (db *RawDB) rollDelegateAmountIndexes(cutoff string) {
	have := make(map[string]bool)
	var withIdx []string
	if err := db.db.Raw(
		"SELECT DISTINCT table_name FROM information_schema.statistics "+
			"WHERE table_schema = DATABASE() AND table_name LIKE 'transactions\\_%' AND index_name = ?",
		txAmountIndexName,
	).Scan(&withIdx).Error; err != nil {
		db.logger.Errorf("list amount-indexed tables: %v", err)
		return
	}
	for _, t := range withIdx {
		have[t] = true
	}

	var all []string
	if err := db.db.Raw(
		"SELECT table_name FROM information_schema.tables " +
			"WHERE table_schema = DATABASE() AND table_name LIKE 'transactions\\_%'",
	).Scan(&all).Error; err != nil {
		db.logger.Errorf("list tx tables: %v", err)
		return
	}
	suffixes := make([]string, 0, len(all))
	for _, t := range all {
		suffix := strings.TrimPrefix(t, "transactions_")
		if _, err := time.Parse("060102", suffix); err != nil {
			continue
		}
		suffixes = append(suffixes, suffix)
	}
	finalized := db.completedResourceTransactionDays(suffixes)

	for _, suffix := range suffixes {
		t := "transactions_" + suffix
		if shouldDropDelegateAmountIndex(suffix, cutoff, finalized[suffix]) {
			if have[t] {
				db.dropIndex(t, txAmountIndexName)
			}
		} else if !have[t] {
			db.ensureIndex(t, txAmountIndexName, txAmountIndexCols)
		}
	}
}

const (
	statsIndexRetainDays = 30
	txDynamicRetainDays  = 14
	txHotRetainDays      = 60
)

func (db *RawDB) reconcileTxCompression(dynamicDays, hotDays, maxTables int) {
	_, _ = reconcileTxCompressionDB(context.Background(), db.db, db.logger, dynamicDays, hotDays, db.TrackingDate(), maxTables, 0)
}

func shouldDropFromStatsIndex(indexName, suffix, cutoff string, summaryDone bool) bool {
	switch indexName {
	case "idx_energy_total":
		return suffix < cutoff || summaryDone
	case "idx_fee_addr":
		return suffix < cutoff && summaryDone
	default:
		return false
	}
}

// reconcileStatsIndexes drops redundant secondary indexes on from_stats_YYMMDD
// tables once they age past retainDays and have been projected into daily_summary_days.
func (db *RawDB) reconcileStatsIndexes(retainDays int) {
	cutoff := time.Now().UTC().AddDate(0, 0, -retainDays).Format("060102")
	var pairs []string
	if err := db.db.Raw(
		"SELECT DISTINCT CONCAT(table_name, '|', index_name) FROM information_schema.statistics " +
			"WHERE table_schema = DATABASE() AND table_name LIKE 'from\\_stats\\_%' " +
			"AND index_name IN ('idx_fee_addr', 'idx_energy_total')",
	).Scan(&pairs).Error; err != nil {
		db.logger.Errorf("list from_stats indexes: %v", err)
		return
	}
	if len(pairs) == 0 {
		return
	}

	type tableIdx struct {
		table   string
		suffix  string
		idxName string
	}
	items := make([]tableIdx, 0, len(pairs))
	suffixSet := make(map[string]struct{})
	for _, p := range pairs {
		i := strings.IndexByte(p, '|')
		if i <= 0 {
			continue
		}
		table := p[:i]
		idxName := p[i+1:]
		suffix := strings.TrimPrefix(table, fromStatsPrefix)
		if len(suffix) != 6 {
			continue
		}
		if _, err := time.Parse("060102", suffix); err != nil {
			continue
		}
		items = append(items, tableIdx{table: table, suffix: suffix, idxName: idxName})
		suffixSet[suffix] = struct{}{}
	}
	if len(items) == 0 {
		return
	}

	suffixes := make([]string, 0, len(suffixSet))
	for s := range suffixSet {
		suffixes = append(suffixes, s)
	}
	completed := db.completedDailySummaryDays(context.Background(), suffixes)
	for _, item := range items {
		if shouldDropFromStatsIndex(item.idxName, item.suffix, cutoff, completed[item.suffix]) {
			db.dropIndex(item.table, item.idxName)
		}
	}
}

// dropIndex drops indexName from tableName, logging and continuing on error.
func (db *RawDB) dropIndex(tableName, indexName string) {
	if err := db.db.Exec("DROP INDEX `" + indexName + "` ON `" + tableName + "`").Error; err != nil {
		db.logger.Errorf("drop index %s on %s: %v", indexName, tableName, err)
		return
	}
	db.logger.Infof("Dropped index %s on %s", indexName, tableName)
}

func generateDate(ts int64) string {
	return time.Unix(ts, 0).In(time.FixedZone("UTC", 0)).Format("060102")
}

func generateWeek(date string) string {
	ts, _ := time.Parse("060102", date)
	year, week := ts.ISOWeek()
	return fmt.Sprintf("%d%02d", year, week)
}

func generateMarketPairDepthDailyKey(day time.Time) string {
	return day.Format("02") + "2500"
}
