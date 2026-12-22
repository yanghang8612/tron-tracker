package tron

import (
	"encoding/hex"
	"strings"
	"sync"
	"time"

	"tron-tracker/config"
	"tron-tracker/database/models"
	"tron-tracker/net"
	"tron-tracker/tron/types"

	"github.com/btcsuite/btcd/btcutil/base58"
	"go.uber.org/zap"
)

const (
	baseUnitsPerToken     int64 = 1_000_000
	maxThreshold          int64 = 9_223_372_036_854
	securityAlertQueueCap       = 128
)

// ExchangeLookup resolves an address against the live exchange cache.
type ExchangeLookup func(addr string) (label string, ok bool)

// ActivityMonitorDeps supplies optional read-only watchlist sources and clock
// hooks so monitors remain decoupled from RawDB and deterministic in tests.
type ActivityMonitorDeps struct {
	DeFi           *config.DeFiConfig
	ValidTokens    [][]string
	ExchangeLookup ExchangeLookup
	Now            func() time.Time
}

type watchedTarget struct {
	Address string
	Label   string
}

type ActivityMonitor struct {
	webhook         string
	securityWebhook string
	aiopsAppKeys    []string
	detectors       []ActivityDetector
	accumulatorByID map[string]*activityAccumulator

	permissionUpdateEnabled   bool
	permissionWatchExchanges  bool
	permissionExplicitTargets map[string]string
	permissionDerivedTargets  map[string]string
	exchangeLookup            ExchangeLookup

	proxyUpgradeEnabled bool
	proxyWatchByHex     map[string]watchedTarget

	defiFlashloanV1Enabled bool
	flashloanWatchByHex    map[string]watchedTarget
	sunswapV1ByHex         map[string]string
	defiV1SwapThreshold    int
	defiAlertCooldown      time.Duration
	defiCooldownMu         sync.Mutex
	defiCooldownByContract map[string]*defiCooldownState
	nowFn                  func() time.Time

	alertMu     sync.Mutex
	alertClosed bool
	alertQueue  chan func()
	alertWG     sync.WaitGroup

	suicideSummaryMu         sync.Mutex
	suicideSummaryByContract map[string]*suicideContractStatistic
}

type ActivityDetector interface {
	Detect(tx *models.Transaction, txID string) (MonitoredActivity, bool)
}

type MonitoredActivity struct {
	Type       string
	ActorLabel string
	Actor      string
	Amount     int64
	Unit       string
	Threshold  int64
	Height     uint
	Index      uint16
	TxID       string
	BucketKey  string
	Fields     []activityField
	Breakdown  []activityAmount
}

type activityField struct {
	Label string
	Value string
}

type activityAmount struct {
	Label  string
	Amount int64
	Unit   string
}

type activityAccumulator struct {
	Type       string
	ActorLabel string
	Actor      string
	Amount     int64
	Unit       string
	TxCount    int
	FirstBlock uint
	LastBlock  uint
	FirstTxID  string
	LastTxID   string
	Breakdown  map[string]activityAmount
}

func NewActivityMonitor(cfg *config.OnChainMonitorConfig) *ActivityMonitor {
	return NewActivityMonitorWithDeps(cfg, ActivityMonitorDeps{})
}

func NewActivityMonitorWithDeps(cfg *config.OnChainMonitorConfig, deps ActivityMonitorDeps) *ActivityMonitor {
	if cfg == nil || !cfg.Enabled {
		return nil
	}

	detectors := make([]ActivityDetector, 0, 3)
	if threshold := thresholdToBaseUnits(cfg.StakeThresholdTRX); threshold > 0 {
		detectors = append(detectors, StakeActivityDetector{threshold: threshold})
	}
	if threshold := thresholdToBaseUnits(cfg.TRXTransferThresholdTRX); threshold > 0 {
		detectors = append(detectors, TRXTransferActivityDetector{threshold: threshold})
	}
	if threshold := thresholdToBaseUnits(cfg.USDTTransferThresholdUSDT); threshold > 0 {
		detectors = append(detectors, USDTTransferActivityDetector{threshold: threshold})
	}

	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	m := &ActivityMonitor{
		webhook:                  strings.TrimSpace(cfg.SlackWebhook),
		securityWebhook:          strings.TrimSpace(cfg.SecuritySlackWebhook),
		aiopsAppKeys:             parseCommaSeparatedValues(cfg.AIOpsAppKeys),
		detectors:                detectors,
		accumulatorByID:          make(map[string]*activityAccumulator),
		exchangeLookup:           deps.ExchangeLookup,
		nowFn:                    nowFn,
		suicideSummaryByContract: make(map[string]*suicideContractStatistic),
	}

	if cfg.PermissionUpdateEnabled {
		m.permissionUpdateEnabled = true
		m.permissionWatchExchanges = boolOrDefault(cfg.PermissionWatchExchanges, true)
		m.permissionExplicitTargets = buildExplicitWatchMap(cfg.PermissionWatchAddresses, "Watchlist", "permission_watch_addresses")
		m.permissionDerivedTargets = buildDerivedWatchMap(
			boolOrDefault(cfg.PermissionWatchTokens, false),
			deps.ValidTokens,
			boolOrDefault(cfg.PermissionWatchDeFi, false),
			deps.DeFi,
		)
		if !m.permissionWatchExchanges && len(m.permissionExplicitTargets) == 0 && len(m.permissionDerivedTargets) == 0 {
			zap.S().Warn("onchain_monitor: permission_update_enabled=true but no watch targets are configured")
		}
	}

	if cfg.ProxyUpgradeEnabled {
		m.proxyUpgradeEnabled = true
		m.proxyWatchByHex = buildHexWatchMap(
			buildExplicitWatchMap(cfg.ProxyUpgradeContracts, "Proxy Watchlist", "proxy_upgrade_contracts"),
			buildDerivedWatchMap(
				boolOrDefault(cfg.ProxyUpgradeWatchTokens, true),
				deps.ValidTokens,
				boolOrDefault(cfg.ProxyUpgradeWatchDeFi, true),
				deps.DeFi,
			),
		)
		if len(m.proxyWatchByHex) == 0 {
			zap.S().Warn("onchain_monitor: proxy_upgrade_enabled=true but no proxy contracts are configured")
		}
	}

	if cfg.DeFiFlashloanV1Enabled {
		m.defiFlashloanV1Enabled = true
		explicitFlashloan := buildExplicitWatchMap(cfg.DeFiFlashloanContracts, "Flashloan Source", "defi_flashloan_contracts")
		m.flashloanWatchByHex = buildHexWatchMap(explicitFlashloan, nil)
		m.sunswapV1ByHex = buildSunSwapV1HexSet(deps.DeFi)
		m.defiV1SwapThreshold = cfg.DeFiV1SwapThreshold
		if m.defiV1SwapThreshold <= 0 {
			m.defiV1SwapThreshold = defaultDeFiV1SwapThreshold
		}
		switch {
		case cfg.DeFiAlertCooldownSec > 0:
			m.defiAlertCooldown = time.Duration(cfg.DeFiAlertCooldownSec) * time.Second
		case cfg.DeFiAlertCooldownSec < 0:
			m.defiAlertCooldown = 0
		default:
			m.defiAlertCooldown = defaultDeFiAlertCooldown
		}
		m.defiCooldownByContract = make(map[string]*defiCooldownState)
		if len(m.flashloanWatchByHex) == 0 {
			zap.S().Warn("onchain_monitor: defi_flashloan_v1_enabled=true but defi_flashloan_contracts has no valid addresses")
		}
	}

	if m.permissionUpdateEnabled || m.proxyUpgradeEnabled || m.defiFlashloanV1Enabled {
		m.startAlertWorker()
	}

	return m
}

func (m *ActivityMonitor) startAlertWorker() {
	m.alertQueue = make(chan func(), securityAlertQueueCap)
	m.alertWG.Add(1)
	go func() {
		defer m.alertWG.Done()
		for task := range m.alertQueue {
			task()
		}
	}()
}

// enqueueAlert dispatches a security alert delivery task asynchronously so
// Slack latency or outages never stall Tracker.doTrackBlock(). When alertQueue
// is nil (e.g. struct-literal unit tests), the task executes synchronously.
func (m *ActivityMonitor) enqueueAlert(task func()) bool {
	if m == nil {
		return false
	}
	m.alertMu.Lock()
	if m.alertClosed {
		m.alertMu.Unlock()
		return false
	}
	if m.alertQueue == nil {
		m.alertMu.Unlock()
		task()
		return true
	}
	select {
	case m.alertQueue <- task:
		m.alertMu.Unlock()
		return true
	default:
		m.alertMu.Unlock()
		zap.S().Warn("onchain_monitor: security alert queue full, dropping alert")
		return false
	}
}

// Close stops accepting new async security alerts and waits for queued
// deliveries to finish.
func (m *ActivityMonitor) Close() {
	if m == nil {
		return
	}
	m.alertMu.Lock()
	if m.alertClosed || m.alertQueue == nil {
		m.alertClosed = true
		m.alertMu.Unlock()
		return
	}
	m.alertClosed = true
	close(m.alertQueue)
	m.alertMu.Unlock()
	m.alertWG.Wait()
}

func boolOrDefault(value *bool, defaultVal bool) bool {
	if value == nil {
		return defaultVal
	}
	return *value
}

func buildExplicitWatchMap(entries [][]string, defaultLabel, configName string) map[string]string {
	targets := make(map[string]string, len(entries))
	for _, entry := range entries {
		if len(entry) == 0 {
			continue
		}
		addr, ok := decodeTRONAddress(entry[0])
		if !ok {
			zap.S().Warnf("onchain_monitor: ignoring invalid address %q in %s", entry[0], configName)
			continue
		}
		label := defaultLabel
		if len(entry) > 1 && strings.TrimSpace(entry[1]) != "" {
			label = strings.TrimSpace(entry[1])
		}
		targets[addr] = label
	}
	return targets
}

func buildDerivedWatchMap(watchTokens bool, validTokens [][]string, watchDeFi bool, defiCfg *config.DeFiConfig) map[string]string {
	targets := make(map[string]string)
	if watchTokens {
		for _, pair := range validTokens {
			if len(pair) == 0 {
				continue
			}
			addr, ok := decodeTRONAddress(pair[0])
			if !ok {
				zap.S().Warnf("onchain_monitor: ignoring invalid address %q in database.valid_tokens", pair[0])
				continue
			}
			label := "Token"
			if len(pair) > 1 && strings.TrimSpace(pair[1]) != "" {
				label = "Token: " + strings.TrimSpace(pair[1])
			}
			targets[addr] = label
		}
	}

	if watchDeFi && defiCfg != nil {
		groups := []struct {
			name  string
			addrs []string
		}{
			{"justlend", defiCfg.JustLend},
			{"bttc", defiCfg.BTTC},
			{"sunswap_v3", defiCfg.SunSwapV3},
			{"sunswap_v2", defiCfg.SunSwapV2},
			{"sunswap_v1", defiCfg.SunSwapV1},
			{"sunpump", defiCfg.SunPump},
			{"usdtcasino", defiCfg.USDTCasino},
		}
		for _, group := range groups {
			tag := "DeFi: " + group.name
			for _, raw := range group.addrs {
				addr, ok := decodeTRONAddress(raw)
				if !ok {
					zap.S().Warnf("onchain_monitor: ignoring invalid address %q in defi.%s", raw, group.name)
					continue
				}
				if existing, exists := targets[addr]; exists {
					if !strings.Contains(existing, tag) {
						targets[addr] = existing + " (" + tag + ")"
					}
					continue
				}
				targets[addr] = tag
			}
		}
	}
	return targets
}

func buildHexWatchMap(primary, secondary map[string]string) map[string]watchedTarget {
	out := make(map[string]watchedTarget, (len(primary)+len(secondary))*2)
	addMap := func(src map[string]string, overwrite bool) {
		for addr, label := range src {
			hex20, hex41, ok := base58ToHexAddresses(addr)
			if !ok {
				continue
			}
			target := watchedTarget{Address: addr, Label: label}
			if overwrite {
				out[hex20] = target
				out[hex41] = target
			} else {
				if _, exists := out[hex20]; !exists {
					out[hex20] = target
				}
				if _, exists := out[hex41]; !exists {
					out[hex41] = target
				}
			}
		}
	}
	addMap(secondary, false)
	addMap(primary, true)
	return out
}

func buildSunSwapV1HexSet(defiCfg *config.DeFiConfig) map[string]string {
	if defiCfg == nil || len(defiCfg.SunSwapV1) == 0 {
		return nil
	}
	out := make(map[string]string, len(defiCfg.SunSwapV1)*2)
	for _, raw := range defiCfg.SunSwapV1 {
		addr, ok := decodeTRONAddress(raw)
		if !ok {
			zap.S().Warnf("onchain_monitor: ignoring invalid address %q in defi.sunswap_v1", raw)
			continue
		}
		hex20, hex41, ok := base58ToHexAddresses(addr)
		if !ok {
			continue
		}
		out[hex20] = addr
		out[hex41] = addr
	}
	return out
}

func isTransactionSucceeded(tx types.Transaction, info *types.TransactionInfo) bool {
	if info == nil {
		return false
	}
	if info.Result != "" &&
		!strings.EqualFold(info.Result, "SUCCESS") &&
		!strings.EqualFold(info.Result, "SUCESS") {
		return false
	}
	if info.Receipt.Result != "" &&
		!strings.EqualFold(info.Receipt.Result, "SUCCESS") &&
		!strings.EqualFold(info.Receipt.Result, "DEFAULT") {
		return false
	}
	for _, r := range tx.Ret {
		if r.Ret != "" &&
			!strings.EqualFold(r.Ret, "SUCCESS") &&
			!strings.EqualFold(r.Ret, "SUCESS") {
			return false
		}
		if r.ContractRet != "" &&
			!strings.EqualFold(r.ContractRet, "SUCCESS") &&
			!strings.EqualFold(r.ContractRet, "DEFAULT") {
			return false
		}
	}
	return true
}

func normalizeHexNoPrefix(s string) string {
	if len(s) >= 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X') {
		s = s[2:]
	}
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'F' {
			return strings.ToLower(s)
		}
	}
	return s
}

func decodeTRONAddress(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	if len(trimmed) == 34 && trimmed[0] == 'T' {
		decoded, version, err := base58.CheckDecode(trimmed)
		if err == nil && version == 0x41 && len(decoded) == 20 {
			return trimmed, true
		}
		return "", false
	}
	return decodeContractAddress(normalizeHexNoPrefix(trimmed))
}

func base58ToHexAddresses(addr string) (hex20, hex41 string, ok bool) {
	b58, ok := decodeTRONAddress(addr)
	if !ok {
		return "", "", false
	}
	decoded, version, err := base58.CheckDecode(b58)
	if err != nil || version != 0x41 || len(decoded) != 20 {
		return "", "", false
	}
	hex20 = hex.EncodeToString(decoded)
	return hex20, "41" + hex20, true
}

func decodeABIAddressWord(wordHex string) (string, bool) {
	return decodeTopicAddress(normalizeHexNoPrefix(wordHex))
}

func parseCommaSeparatedValues(value string) []string {
	values := make([]string, 0)
	seen := make(map[string]struct{})
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if _, exists := seen[item]; exists {
			continue
		}
		seen[item] = struct{}{}
		values = append(values, item)
	}
	return values
}

func (m *ActivityMonitor) ReportIfLarge(tx *models.Transaction, txID string) {
	if msg, ok := m.buildAlertIfLarge(tx, txID); ok {
		net.ReportOnChainMonitorMessageToSlack(m.webhook, msg)
	}
}

func (m *ActivityMonitor) buildAlertIfLarge(tx *models.Transaction, txID string) (net.SlackMessage, bool) {
	if m == nil || tx == nil || tx.Result != 1 {
		return net.SlackMessage{}, false
	}

	activity, ok := m.detect(tx, txID)
	if !ok || activity.Amount <= 0 || activity.Threshold <= 0 {
		return net.SlackMessage{}, false
	}

	if activity.Amount >= activity.Threshold {
		delete(m.accumulatorByID, activity.BucketKey)
		return formatActivityAlert(activity), true
	}

	if m.accumulatorByID == nil {
		m.accumulatorByID = make(map[string]*activityAccumulator)
	}

	accumulator := m.accumulatorByID[activity.BucketKey]
	if accumulator == nil {
		accumulator = newActivityAccumulator(activity)
		m.accumulatorByID[activity.BucketKey] = accumulator
	}
	accumulator.Add(activity)

	if accumulator.Amount < activity.Threshold {
		return net.SlackMessage{}, false
	}

	msg := formatCumulativeActivityAlert(accumulator)
	delete(m.accumulatorByID, activity.BucketKey)
	return msg, true
}

func (m *ActivityMonitor) detect(tx *models.Transaction, txID string) (MonitoredActivity, bool) {
	for _, detector := range m.detectors {
		if activity, ok := detector.Detect(tx, txID); ok {
			return activity, true
		}
	}
	return MonitoredActivity{}, false
}

func newActivityAccumulator(activity MonitoredActivity) *activityAccumulator {
	return &activityAccumulator{
		Type:       activity.Type,
		ActorLabel: activity.ActorLabel,
		Actor:      activity.Actor,
		Unit:       activity.Unit,
		FirstBlock: activity.Height,
		FirstTxID:  activity.TxID,
		Breakdown:  make(map[string]activityAmount),
	}
}

func (a *activityAccumulator) Add(activity MonitoredActivity) {
	a.Amount += activity.Amount
	a.TxCount++
	a.LastBlock = activity.Height
	a.LastTxID = activity.TxID

	for _, item := range activity.Breakdown {
		key := item.Label + "\x00" + item.Unit
		existing := a.Breakdown[key]
		existing.Label = item.Label
		existing.Unit = item.Unit
		existing.Amount += item.Amount
		a.Breakdown[key] = existing
	}
}

func thresholdToBaseUnits(threshold int64) int64 {
	if threshold <= 0 {
		return 0
	}
	if threshold > maxThreshold {
		threshold = maxThreshold
	}
	return threshold * baseUnitsPerToken
}

func activityBucketKey(parts ...string) string {
	return strings.Join(parts, "\x00")
}
