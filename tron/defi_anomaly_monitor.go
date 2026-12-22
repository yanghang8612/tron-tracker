package tron

import (
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"tron-tracker/net"
	"tron-tracker/tron/types"
)

const (
	// SunSwap V1 Exchange swap event signatures (lowercase Keccak-256 without 0x)
	topicSunSwapV1TokenPurchase = "cd60aa75dea3072fbc07ae6d7d856b5dc5f4eee88854f5b4abf7b680ef8bc50f" // TokenPurchase(address,uint256,uint256)
	topicSunSwapV1TrxPurchase   = "dad9ec5c9b9c82bf6927bf0b64293dcdd1f82c92793aef3c5f26d7b93a4a5306" // TrxPurchase(address,uint256,uint256)

	defaultDeFiV1SwapThreshold   = 8
	defaultDeFiAlertCooldown     = 10 * time.Minute
	defiDeliveryFailureBackoff   = 30 * time.Second
	maxDeFiCooldownTrackedKeys   = 1024
	defiCooldownOverflowKey      = "__overflow__"
	maxDisplayedFlashloanSources = 4
)

type defiCooldownState struct {
	lastAlertAt     time.Time
	suppressedCount int
}

type defiCooldownReservation struct {
	key        string
	hadPrev    bool
	prevState  defiCooldownState
	reservedAt time.Time
}

type defiFlashloanV1Activity struct {
	Height              uint
	Index               uint16
	TxID                string
	TxOwner             string
	CalledContract      string
	FlashloanSources    []string
	FlashloanOutCount   int
	FlashloanInCount    int
	V1SwapCount         int
	KnownV1SwapCount    int
	DistinctV1PoolCount int
	InternalTxCount     int
	SuppressedCount     int
}

// ReportDeFiFlashloanV1Swap alerts when a single succeeded transaction moves
// value with a watched flashloan source (e.g. SunSwap V4 PoolManager) and
// executes a high number of SunSwap V1 swaps, subject to bounded cooldown.
func (m *ActivityMonitor) ReportDeFiFlashloanV1Swap(
	tx types.Transaction, info *types.TransactionInfo, height uint, index uint16, calledContract string,
) {
	if m == nil || !m.defiFlashloanV1Enabled {
		return
	}

	activity, ok := m.detectDeFiFlashloanV1Swap(tx, info, height, index, calledContract)
	if !ok {
		return
	}

	now := time.Now()
	if m.nowFn != nil {
		now = m.nowFn()
	}

	cooldownKey := defiCooldownKey(activity.CalledContract, activity.TxOwner)
	reservation, suppressed, allowed := m.reserveDeFiAlert(cooldownKey, now)
	if !allowed {
		return
	}
	activity.SuppressedCount = suppressed

	msg := formatDeFiFlashloanV1Alert(activity)
	webhook := m.securityWebhook
	if !m.enqueueAlert(func() {
		if !net.ReportOnChainMonitorMessageToSlackWithResult(webhook, msg) {
			m.rollbackDeFiAlertOnFailure(reservation)
		}
	}) {
		m.rollbackDeFiAlertOnFailure(reservation)
	}
}

func (m *ActivityMonitor) detectDeFiFlashloanV1Swap(
	tx types.Transaction, info *types.TransactionInfo, height uint, index uint16, calledContract string,
) (defiFlashloanV1Activity, bool) {
	if m == nil || !m.defiFlashloanV1Enabled || len(m.flashloanWatchByHex) == 0 ||
		!isTransactionSucceeded(tx, info) {
		return defiFlashloanV1Activity{}, false
	}

	threshold := m.defiV1SwapThreshold
	if threshold <= 0 {
		threshold = defaultDeFiV1SwapThreshold
	}
	// Fast-path pruning: skip transactions that cannot possibly meet the V1 swap threshold.
	if len(info.Logs) < threshold {
		return defiFlashloanV1Activity{}, false
	}

	v1SwapCount := 0
	knownV1SwapCount := 0
	var v1Pools map[string]struct{}

	for _, lg := range info.Logs {
		if !isValidSunSwapV1SwapLog(lg) {
			continue
		}
		v1SwapCount++
		poolHex := canonicalHex20(normalizeHexNoPrefix(lg.Address))
		if poolHex != "" {
			if v1Pools == nil {
				v1Pools = make(map[string]struct{})
			}
			v1Pools[poolHex] = struct{}{}
			if _, known := m.sunswapV1ByHex[poolHex]; known {
				knownV1SwapCount++
			}
		}
	}
	if v1SwapCount < threshold {
		return defiFlashloanV1Activity{}, false
	}
	// When known SunSwap V1 pools are configured, require at least one verified
	// V1 pool so arbitrary contracts emitting dummy TokenPurchase logs cannot spoof alerts.
	if len(m.sunswapV1ByHex) > 0 && knownV1SwapCount == 0 {
		return defiFlashloanV1Activity{}, false
	}

	sourceSeen := make(map[string]struct{})
	var flashloanSources []string
	recordSource := func(target watchedTarget) {
		if _, exists := sourceSeen[target.Address]; exists {
			return
		}
		sourceSeen[target.Address] = struct{}{}
		flashloanSources = append(flashloanSources, fmt.Sprintf("%s (`%s`)", escapeSlackMrkdwn(target.Label), target.Address))
	}

	// Detect real value movement (TRC-20 Transfers or native TRX internal transfers)
	// involving watched flashloan sources. This avoids false positives from read-only
	// STATICCALLs and still works when FullNode has vm.saveInternalTx = false.
	flashloanOutCount := 0
	flashloanInCount := 0
	for _, lg := range info.Logs {
		if len(lg.Topics) != 3 || normalizeHexNoPrefix(lg.Topics[0]) != TransferTopic {
			continue
		}
		if !isPositiveHexUint256(lg.Data) {
			continue
		}
		if fromHex, ok := decodeTopicHex20(lg.Topics[1]); ok {
			if target, watched := m.flashloanWatchByHex[fromHex]; watched {
				flashloanOutCount++
				recordSource(target)
			}
		}
		if toHex, ok := decodeTopicHex20(lg.Topics[2]); ok {
			if target, watched := m.flashloanWatchByHex[toHex]; watched {
				flashloanInCount++
				recordSource(target)
			}
		}
	}

	internalTxCount := 0
	for _, internalTx := range info.InternalTxs {
		if internalTx.Rejected {
			continue
		}
		internalTxCount++
		if !hasPositiveCallValue(internalTx.CallValueInfo) {
			continue
		}
		if internalTx.From != "" {
			if target, watched := m.flashloanWatchByHex[normalizeHexNoPrefix(internalTx.From)]; watched {
				flashloanOutCount++
				recordSource(target)
			}
		}
		if internalTx.To != "" {
			if target, watched := m.flashloanWatchByHex[normalizeHexNoPrefix(internalTx.To)]; watched {
				flashloanInCount++
				recordSource(target)
			}
		}
	}

	if len(flashloanSources) == 0 || (flashloanOutCount == 0 && flashloanInCount == 0) {
		return defiFlashloanV1Activity{}, false
	}
	sort.Strings(flashloanSources)

	txID := info.ID
	if txID == "" {
		txID = tx.TxID
	}

	txOwner := ""
	if len(tx.RawData.Contract) > 0 {
		if rawOwner, ok := tx.RawData.Contract[0].Parameter.Value["owner_address"].(string); ok {
			if decoded, ok := decodeTRONAddress(rawOwner); ok {
				txOwner = decoded
			}
		}
	}

	caller := calledContract
	if caller == "" {
		caller = txOwner
	}

	return defiFlashloanV1Activity{
		Height:              height,
		Index:               index,
		TxID:                txID,
		TxOwner:             txOwner,
		CalledContract:      caller,
		FlashloanSources:    flashloanSources,
		FlashloanOutCount:   flashloanOutCount,
		FlashloanInCount:    flashloanInCount,
		V1SwapCount:         v1SwapCount,
		KnownV1SwapCount:    knownV1SwapCount,
		DistinctV1PoolCount: len(v1Pools),
		InternalTxCount:     internalTxCount,
	}, true
}

// isValidSunSwapV1SwapLog validates the exact SunSwap V1 Exchange swap event
// ABI shape: TokenPurchase(address indexed buyer, uint256 indexed trx_sold,
// uint256 indexed tokens_bought) or TrxPurchase(...) -> 4 topics and empty data.
func isValidSunSwapV1SwapLog(lg types.Log) bool {
	if len(lg.Topics) != 4 || len(lg.Data) != 0 {
		return false
	}
	topic0 := normalizeHexNoPrefix(lg.Topics[0])
	if topic0 != topicSunSwapV1TokenPurchase && topic0 != topicSunSwapV1TrxPurchase {
		return false
	}
	_, ok := decodeABIAddressWord(lg.Topics[1])
	return ok
}

func decodeTopicHex20(topicHex string) (string, bool) {
	norm := normalizeHexNoPrefix(topicHex)
	if len(norm) != 64 {
		return "", false
	}
	raw, err := hex.DecodeString(norm)
	if err != nil || len(raw) != 32 {
		return "", false
	}
	for _, b := range raw[:12] {
		if b != 0 {
			return "", false
		}
	}
	return norm[24:], true
}

func isPositiveHexUint256(dataHex string) bool {
	norm := normalizeHexNoPrefix(dataHex)
	if len(norm) == 0 || len(norm) > 64 {
		return false
	}
	raw, err := hex.DecodeString(norm)
	if err != nil || len(raw) == 0 {
		return false
	}
	for _, b := range raw {
		if b != 0 {
			return true
		}
	}
	return false
}

func hasPositiveCallValue(values []types.InternalCallValue) bool {
	for _, v := range values {
		if v.CallValue > 0 {
			return true
		}
	}
	return false
}

func canonicalHex20(addrHex string) string {
	if len(addrHex) == 42 && strings.HasPrefix(addrHex, "41") {
		return addrHex[2:]
	}
	if len(addrHex) == 40 {
		return addrHex
	}
	return addrHex
}

func defiCooldownKey(calledContract, txOwner string) string {
	if calledContract == "" && txOwner == "" {
		return "unknown"
	}
	if txOwner == "" || txOwner == calledContract {
		return calledContract
	}
	return calledContract + "\x00" + txOwner
}

func (m *ActivityMonitor) reserveDeFiAlert(key string, now time.Time) (defiCooldownReservation, int, bool) {
	if m.defiAlertCooldown <= 0 {
		return defiCooldownReservation{}, 0, true
	}

	m.defiCooldownMu.Lock()
	defer m.defiCooldownMu.Unlock()

	if m.defiCooldownByContract == nil {
		m.defiCooldownByContract = make(map[string]*defiCooldownState)
	}

	if state, exists := m.defiCooldownByContract[key]; exists {
		if now.Sub(state.lastAlertAt) < m.defiAlertCooldown {
			state.suppressedCount++
			return defiCooldownReservation{}, 0, false
		}
		prev := *state
		state.lastAlertAt = now
		state.suppressedCount = 0
		return defiCooldownReservation{
			key:        key,
			hadPrev:    true,
			prevState:  prev,
			reservedAt: now,
		}, prev.suppressedCount, true
	}

	if len(m.defiCooldownByContract) >= maxDeFiCooldownTrackedKeys {
		for k, st := range m.defiCooldownByContract {
			if k != defiCooldownOverflowKey && now.Sub(st.lastAlertAt) >= m.defiAlertCooldown {
				delete(m.defiCooldownByContract, k)
			}
		}
		// Strictly cap map size to prevent unbounded memory/CPU growth or
		// ephemeral-contract alert storms when >1024 active keys trigger concurrently.
		if len(m.defiCooldownByContract) >= maxDeFiCooldownTrackedKeys {
			key = defiCooldownOverflowKey
			if state, exists := m.defiCooldownByContract[key]; exists {
				if now.Sub(state.lastAlertAt) < m.defiAlertCooldown {
					state.suppressedCount++
					return defiCooldownReservation{}, 0, false
				}
				prev := *state
				state.lastAlertAt = now
				state.suppressedCount = 0
				return defiCooldownReservation{
					key:        key,
					hadPrev:    true,
					prevState:  prev,
					reservedAt: now,
				}, prev.suppressedCount, true
			}
		}
	}

	m.defiCooldownByContract[key] = &defiCooldownState{lastAlertAt: now}
	return defiCooldownReservation{
		key:        key,
		hadPrev:    false,
		reservedAt: now,
	}, 0, true
}

func (m *ActivityMonitor) rollbackDeFiAlertOnFailure(res defiCooldownReservation) {
	if m == nil || m.defiAlertCooldown <= 0 || res.key == "" {
		return
	}

	m.defiCooldownMu.Lock()
	defer m.defiCooldownMu.Unlock()

	state, exists := m.defiCooldownByContract[res.key]
	if !exists || !state.lastAlertAt.Equal(res.reservedAt) {
		return
	}

	// Keep a short retry backoff rather than consuming the full cooldown so
	// transient Slack failures do not suppress alerts for 10 minutes, while
	// persistent webhook outages still cannot flood retries every block.
	backoff := defiDeliveryFailureBackoff
	if backoff > m.defiAlertCooldown {
		backoff = m.defiAlertCooldown
	}
	state.lastAlertAt = res.reservedAt.Add(-m.defiAlertCooldown + backoff)
	if res.hadPrev {
		state.suppressedCount += res.prevState.suppressedCount
	}
}

func formatDeFiFlashloanV1Alert(activity defiFlashloanV1Activity) net.SlackMessage {
	caller := activity.CalledContract
	if caller == "" {
		caller = "unknown"
	}

	sources := activity.FlashloanSources
	if len(sources) > maxDisplayedFlashloanSources {
		sources = append(append([]string(nil), sources[:maxDisplayedFlashloanSources]...),
			fmt.Sprintf("+%d more", len(activity.FlashloanSources)-maxDisplayedFlashloanSources))
	}

	fields := []activityField{
		{Label: "Called Contract", Value: "`" + sanitizeSlackCode(caller) + "`"},
		{Label: "V4 / Flashloan Source", Value: strings.Join(sources, ", ")},
		{Label: "Source Value Flow", Value: fmt.Sprintf("`%d` out / `%d` in", activity.FlashloanOutCount, activity.FlashloanInCount)},
		{Label: "V1 Swap Logs", Value: fmt.Sprintf("`%d` (`%d` pools, `%d` known V1)",
			activity.V1SwapCount, activity.DistinctV1PoolCount, activity.KnownV1SwapCount)},
		{Label: "Internal Calls", Value: fmt.Sprintf("`%d`", activity.InternalTxCount)},
		{Label: "Block / Index", Value: fmt.Sprintf("`%d / %d`", activity.Height, activity.Index)},
	}
	if activity.TxOwner != "" && activity.TxOwner != caller {
		fields = append(fields, activityField{
			Label: "Sender",
			Value: "`" + sanitizeSlackCode(activity.TxOwner) + "`",
		})
	}
	if activity.SuppressedCount > 0 {
		fields = append(fields, activityField{
			Label: "Suppressed (Cooldown)",
			Value: fmt.Sprintf("`%d`", activity.SuppressedCount),
		})
	}

	ctx := contextElements(activity.TxID, "")
	if activity.CalledContract != "" {
		ctx = append(ctx, mrkdwnText(formatTronAddressURL(activity.CalledContract, "Contract")))
	}

	return net.SlackMessage{
		Text: fmt.Sprintf("TRON suspected DeFi flashloan / V4 + high-freq V1 swap: contract=%s v1_swaps=%d flow=%d/%d tx=%s",
			caller, activity.V1SwapCount, activity.FlashloanOutCount, activity.FlashloanInCount, activity.TxID),
		Blocks: alertBlocks(
			"TRON Suspected DeFi Flashloan / V4 + High-Freq V1 Swap Alert",
			slackFields(fields),
			ctx,
		),
	}
}
