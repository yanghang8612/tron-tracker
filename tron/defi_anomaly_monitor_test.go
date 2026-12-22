package tron

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"tron-tracker/config"
	"tron-tracker/net"
	"tron-tracker/tron/types"

	"github.com/ethereum/go-ethereum/crypto"
)

func TestSunSwapV1SwapTopicHashesMatchKeccak256(t *testing.T) {
	cases := []struct {
		signature string
		got       string
	}{
		{"TokenPurchase(address,uint256,uint256)", topicSunSwapV1TokenPurchase},
		{"TrxPurchase(address,uint256,uint256)", topicSunSwapV1TrxPurchase},
	}
	for _, tc := range cases {
		want := strings.TrimPrefix(crypto.Keccak256Hash([]byte(tc.signature)).Hex(), "0x")
		if tc.got != want {
			t.Errorf("%s: got %s, want %s", tc.signature, tc.got, want)
		}
	}
}

func TestDetectDeFiFlashloanV1Swap(t *testing.T) {
	const (
		v4PoolManager = "TVjuTE3V5bMVdpfNhid8kD2v35T2k1u1Br"
		usdtAddr      = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
		knownV1Pool   = "TA3ws2ibLbWDTgCRPkBD6E3XHSPVox2Fca"
		otherV1Pool   = "TNPeeaaFB7K9cmo4uQpcU32zGK8G1NYqeL"
		attackerA     = "TLyqzVGLV1srkB7dToTAEqgDSfPtXRJZYH"
		attackerB     = "TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7"
		universalRtr  = "TQqgNg13s2DjvXhW1ky4v6TsR8wZGvb7Y4"
		senderA       = "THPvaUhoh2Qn2y9THCZML3H815hhFhn5YC"
		senderB       = "TUpMhErZL2fhh4sVNULAbNKLokS4GjC1F4"
	)

	_, v4Hex41, _ := base58ToHexAddresses(v4PoolManager)
	usdtHex20, _, _ := base58ToHexAddresses(usdtAddr)
	knownV1Hex20, knownV1Hex41, _ := base58ToHexAddresses(knownV1Pool)
	otherV1Hex20, _, _ := base58ToHexAddresses(otherV1Pool)
	_, attackerAHex41, _ := base58ToHexAddresses(attackerA)
	_, senderAHex41, _ := base58ToHexAddresses(senderA)
	_, senderBHex41, _ := base58ToHexAddresses(senderB)

	v4Word := abiAddressWord(t, v4PoolManager)
	attackerAWord := abiAddressWord(t, attackerA)
	amountWord := strings.Repeat("0", 58) + "0f4240" // 1_000_000

	now := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)
	securityMsgs := make(chan net.SlackMessage, 8)
	var failWebhook atomic.Bool
	securitySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failWebhook.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		var msg net.SlackMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode defi msg: %v", err)
		}
		securityMsgs <- msg
		w.WriteHeader(http.StatusOK)
	}))
	defer securitySrv.Close()

	monitor := NewActivityMonitorWithDeps(&config.OnChainMonitorConfig{
		Enabled:                true,
		SecuritySlackWebhook:   securitySrv.URL,
		DeFiFlashloanV1Enabled: true,
		DeFiFlashloanContracts: [][]string{
			{v4PoolManager, "SunSwap V4 PoolManager"},
		},
		DeFiV1SwapThreshold:  4,
		DeFiAlertCooldownSec: 600,
	}, ActivityMonitorDeps{
		DeFi: &config.DeFiConfig{
			SunSwapV1: []string{knownV1Pool},
		},
		Now: func() time.Time { return now },
	})
	t.Cleanup(monitor.Close)

	makeValidV1Logs := func(count int, useKnown bool) []types.Log {
		logs := make([]types.Log, 0, count)
		for i := 0; i < count; i++ {
			topic := topicSunSwapV1TokenPurchase
			pool := knownV1Hex20
			if !useKnown {
				pool = otherV1Hex20
			} else if i == 1 {
				// Mix 41-prefixed and 20-byte representations of the same pool to verify canonical dedup.
				pool = knownV1Hex41
			} else if i == count-1 {
				pool = otherV1Hex20
			}
			if i%2 == 1 {
				topic = topicSunSwapV1TrxPurchase
			}
			logs = append(logs, types.Log{
				Address: pool,
				Topics:  []string{topic, attackerAWord, amountWord, amountWord},
				Data:    "",
			})
		}
		return logs
	}

	makeTransferLogs := func() []types.Log {
		return []types.Log{
			{Address: usdtHex20, Topics: []string{TransferTopic, v4Word, attackerAWord}, Data: amountWord},
			{Address: usdtHex20, Topics: []string{TransferTopic, attackerAWord, v4Word}, Data: amountWord},
		}
	}

	makeTxWithOwner := func(ownerHex41 string) types.Transaction {
		var tx types.Transaction
		payload := fmt.Sprintf(`{"ret":[{"contractRet":"SUCCESS"}],"raw_data":{"contract":[{"type":"TriggerSmartContract","parameter":{"value":{"owner_address":%q}}}]}}`, ownerHex41)
		if err := json.Unmarshal([]byte(payload), &tx); err != nil {
			t.Fatalf("unmarshal tx: %v", err)
		}
		return tx
	}

	okTxA := makeTxWithOwner(senderAHex41)
	okTxB := makeTxWithOwner(senderBHex41)

	t.Run("normal multi-hop below threshold does not trigger", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "tx-low",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    append(makeValidV1Logs(3, true), makeTransferLogs()...),
		}
		if _, ok := monitor.detectDeFiFlashloanV1Swap(okTxA, info, 1, 0, attackerA); ok {
			t.Fatal("below-threshold tx should not trigger")
		}
	})

	t.Run("malformed 1-topic V1 logs are rejected", func(t *testing.T) {
		badLogs := make([]types.Log, 0, 8)
		for i := 0; i < 6; i++ {
			badLogs = append(badLogs, types.Log{Address: knownV1Hex20, Topics: []string{topicSunSwapV1TokenPurchase}})
		}
		badLogs = append(badLogs, makeTransferLogs()...)
		info := &types.TransactionInfo{
			ID:      "tx-malformed-v1",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    badLogs,
		}
		if _, ok := monitor.detectDeFiFlashloanV1Swap(okTxA, info, 1, 0, attackerA); ok {
			t.Fatal("malformed 1-topic V1 logs must be rejected")
		}
	})

	t.Run("unknown-pool spoofed V1 logs rejected when sunswap_v1 is configured", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "tx-spoof-v1",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    append(makeValidV1Logs(6, false), makeTransferLogs()...),
		}
		if _, ok := monitor.detectDeFiFlashloanV1Swap(okTxA, info, 1, 0, attackerA); ok {
			t.Fatal("spoofed V1 logs with zero known V1 pools must be rejected")
		}
	})

	t.Run("read-only STATICCALL with zero CallValue and no Transfer log does not trigger", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "tx-staticcall",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    makeValidV1Logs(6, true),
			InternalTxs: []types.InternalTx{
				{From: attackerAHex41, To: v4Hex41, Note: "63616c6c"},
			},
		}
		if _, ok := monitor.detectDeFiFlashloanV1Swap(okTxA, info, 1, 0, attackerA); ok {
			t.Fatal("zero-value STATICCALL to PoolManager must not trigger")
		}
	})

	t.Run("TRC-20 Transfer flow triggers even when InternalTxs is empty (vm.saveInternalTx=false)", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "tx-no-internals",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    append(makeValidV1Logs(5, true), makeTransferLogs()...),
		}
		act, ok := monitor.detectDeFiFlashloanV1Swap(okTxA, info, 90000050, 1, attackerA)
		if !ok {
			t.Fatal("expected TRC-20 Transfer flow involving PoolManager to trigger without InternalTxs")
		}
		if act.FlashloanOutCount != 1 || act.FlashloanInCount != 1 {
			t.Fatalf("flow = %d/%d, want 1/1", act.FlashloanOutCount, act.FlashloanInCount)
		}
		if act.DistinctV1PoolCount != 2 {
			t.Fatalf("DistinctV1PoolCount = %d, want 2 (canonicalized 20-byte vs 41-prefixed)", act.DistinctV1PoolCount)
		}
	})

	t.Run("native TRX CallValueInfo flow on PoolManager triggers", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "tx-trx-flashloan",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    makeValidV1Logs(5, true),
			InternalTxs: []types.InternalTx{
				{From: v4Hex41, To: attackerAHex41, CallValueInfo: []types.InternalCallValue{{CallValue: 100_000_000}}},
				{From: attackerAHex41, To: v4Hex41, CallValueInfo: []types.InternalCallValue{{CallValue: 100_000_000}}},
			},
		}
		act, ok := monitor.detectDeFiFlashloanV1Swap(okTxA, info, 90000060, 2, attackerA)
		if !ok || act.FlashloanOutCount != 1 || act.FlashloanInCount != 1 {
			t.Fatalf("expected TRX CallValueInfo flow to trigger with 1/1, got ok=%v act=%#v", ok, act)
		}
	})

	t.Run("failed transaction does not trigger", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "tx-failed",
			Result:  "FAILED",
			Receipt: types.Receipt{Result: "REVERT"},
			Logs:    append(makeValidV1Logs(6, true), makeTransferLogs()...),
		}
		if _, ok := monitor.detectDeFiFlashloanV1Swap(okTxA, info, 1, 0, attackerA); ok {
			t.Fatal("failed tx should not trigger")
		}
	})

	t.Run("shared router does not suppress alerts for different senders and enforces per-(contract,sender) cooldown", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "tx-v4-v1-1",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    append(makeValidV1Logs(5, true), makeTransferLogs()...),
			InternalTxs: []types.InternalTx{
				{From: attackerAHex41, To: v4Hex41},
			},
		}

		// 1st alert for (universalRtr, senderA) -> sent
		monitor.ReportDeFiFlashloanV1Swap(okTxA, info, 90000100, 1, universalRtr)
		first := <-securityMsgs
		firstText := slackMessageText(first)
		for _, want := range []string{
			"TRON Suspected DeFi Flashloan / V4 + High-Freq V1 Swap Alert",
			universalRtr,
			"SunSwap V4 PoolManager",
			v4PoolManager,
			"`1` out / `1` in",
			"`5` (`2` pools, `4` known V1)",
			senderA,
			"https://tronscan.io/#/transaction/tx-v4-v1-1",
		} {
			if !strings.Contains(firstText, want) {
				t.Fatalf("first alert missing %q:\n%s", want, firstText)
			}
		}
		if strings.Contains(firstText, "<@U01DFGWQ2JK>") || strings.Contains(firstText, "<!channel>") {
			t.Fatalf("observation DeFi alert should not include mentions:\n%s", firstText)
		}

		// 2nd and 3rd alerts for same (universalRtr, senderA) within 600s -> suppressed
		now = now.Add(2 * time.Minute)
		info.ID = "tx-v4-v1-2"
		monitor.ReportDeFiFlashloanV1Swap(okTxA, info, 90000140, 2, universalRtr)
		now = now.Add(2 * time.Minute)
		info.ID = "tx-v4-v1-3"
		monitor.ReportDeFiFlashloanV1Swap(okTxA, info, 90000180, 3, universalRtr)

		// Different senderB through SAME shared UniversalRouter is NOT suppressed
		info.ID = "tx-v4-v1-b"
		monitor.ReportDeFiFlashloanV1Swap(okTxB, info, 90000181, 4, universalRtr)
		otherMsg := <-securityMsgs
		if !strings.Contains(slackMessageText(otherMsg), senderB) {
			t.Fatalf("expected alert for senderB through shared router, got:\n%s", slackMessageText(otherMsg))
		}

		// After cooldown expires for (universalRtr, senderA) -> sends again with suppressed count = 2
		now = now.Add(7 * time.Minute)
		info.ID = "tx-v4-v1-4"
		monitor.ReportDeFiFlashloanV1Swap(okTxA, info, 90000320, 5, universalRtr)
		resumed := <-securityMsgs
		resumedText := slackMessageText(resumed)
		if !strings.Contains(resumedText, "*Suppressed (Cooldown)*\n`2`") {
			t.Fatalf("resumed alert missing suppressed count:\n%s", resumedText)
		}
	})

	t.Run("failed Slack delivery rolls back cooldown to short backoff instead of 600s blackout", func(t *testing.T) {
		failWebhook.Store(true)
		info := &types.TransactionInfo{
			ID:      "tx-fail-delivery-1",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs:    append(makeValidV1Logs(5, true), makeTransferLogs()...),
		}
		monitor.ReportDeFiFlashloanV1Swap(okTxA, info, 90000400, 1, attackerB)
		// Wait briefly for async worker to observe HTTP 500 and roll back cooldown.
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			monitor.defiCooldownMu.Lock()
			st := monitor.defiCooldownByContract[defiCooldownKey(attackerB, senderA)]
			rolledBack := st != nil && st.lastAlertAt.Before(now)
			monitor.defiCooldownMu.Unlock()
			if rolledBack {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}

		failWebhook.Store(false)
		// After short 35s backoff (much less than 600s cooldown), retry succeeds.
		now = now.Add(35 * time.Second)
		info.ID = "tx-fail-delivery-2"
		monitor.ReportDeFiFlashloanV1Swap(okTxA, info, 90000412, 2, attackerB)
		recovered := <-securityMsgs
		if !strings.Contains(slackMessageText(recovered), "tx-fail-delivery-2") {
			t.Fatalf("expected recovery alert after short failure backoff, got:\n%s", slackMessageText(recovered))
		}
	})

	t.Run("cooldown map strictly caps memory under ephemeral contract burst", func(t *testing.T) {
		burstMonitor := &ActivityMonitor{
			defiAlertCooldown:      10 * time.Minute,
			defiCooldownByContract: make(map[string]*defiCooldownState),
		}
		t0 := time.Date(2026, 12, 22, 17, 0, 0, 0, time.UTC)
		overflowAllowed := 0
		for i := 0; i < maxDeFiCooldownTrackedKeys+200; i++ {
			_, _, ok := burstMonitor.reserveDeFiAlert(fmt.Sprintf("TContract%d", i), t0)
			if i >= maxDeFiCooldownTrackedKeys && ok {
				overflowAllowed++
			}
		}
		if got := len(burstMonitor.defiCooldownByContract); got > maxDeFiCooldownTrackedKeys+1 {
			t.Fatalf("cooldown map size = %d, want <= %d", got, maxDeFiCooldownTrackedKeys+1)
		}
		if overflowAllowed != 1 {
			t.Fatalf("overflow allowed = %d, want 1 (shared overflow cooldown)", overflowAllowed)
		}
	})
}
