package tron

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tron-tracker/config"
	"tron-tracker/net"
	"tron-tracker/tron/types"

	"github.com/ethereum/go-ethereum/crypto"
)

func TestProxyUpgradeEventTopicHashesMatchKeccak256(t *testing.T) {
	cases := []struct {
		signature string
		got       string
	}{
		{"Upgraded(address)", topicEIP1967Upgraded},
		{"AdminChanged(address,address)", topicEIP1967AdminChanged},
		{"BeaconUpgraded(address)", topicEIP1967BeaconUpgraded},
		{"NewImplementation(address,address)", topicNewImplementation},
		{"NewPendingImplementation(address,address)", topicNewPendingImplementation},
		{"NewAdmin(address,address)", topicNewAdmin},
		{"NewPendingAdmin(address,address)", topicNewPendingAdmin},
		{"Deprecate(address)", topicDeprecate},
		{"ProxyOwnershipTransferred(address,address)", topicProxyOwnershipTransferred},
		{"ProxyUpdated(address,address)", topicProxyUpdated},
		{"ProxyOwnerUpdate(address,address)", topicProxyOwnerUpdate},
		{"OwnerUpdate(address,address)", topicOwnerUpdate},
	}

	for _, tc := range cases {
		want := strings.TrimPrefix(crypto.Keccak256Hash([]byte(tc.signature)).Hex(), "0x")
		if tc.got != want {
			t.Errorf("%s: got %s, want %s", tc.signature, tc.got, want)
		}
	}
}

func TestDetectProxyUpgradesAllSupportedEvents(t *testing.T) {
	const (
		usdtAddr     = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
		usddAddr     = "TXDk8mbtRbXeYuMNS83CfKPaYYT8XWv9Hz"
		tusdAddr     = "TUpMhErZL2fhh4sVNULAbNKLokS4GjC1F4"
		unitroller   = "TGjYzgCyPobsNS9n6WcbdLVR9dH7mWqFx7"
		bttcProxy    = "TB183GXRHjhd6gN81tRgkhxxVKVZqV2iE6"
		customProxy  = "TThzxNRLrW2Brp9DcTQU8i4Wd9udCWEdZ3"
		oldAddrB58   = "TNPeeaaFB7K9cmo4uQpcU32zGK8G1NYqeL"
		newAddrB58   = "TLyqzVGLV1srkB7dToTAEqgDSfPtXRJZYH"
		unwatchedB58 = "TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7"
	)

	usdtHex20, _, _ := base58ToHexAddresses(usdtAddr)
	usddHex20, _, _ := base58ToHexAddresses(usddAddr)
	tusdHex20, _, _ := base58ToHexAddresses(tusdAddr)
	unitrollerHex20, _, _ := base58ToHexAddresses(unitroller)
	bttcHex20, _, _ := base58ToHexAddresses(bttcProxy)
	customHex20, customHex41, _ := base58ToHexAddresses(customProxy)
	unwatchedHex20, _, _ := base58ToHexAddresses(unwatchedB58)

	oldWord := abiAddressWord(t, oldAddrB58)
	newWord := abiAddressWord(t, newAddrB58)
	zeroWord := strings.Repeat("0", 64)

	monitor := NewActivityMonitorWithDeps(&config.OnChainMonitorConfig{
		Enabled:             true,
		ProxyUpgradeEnabled: true,
		ProxyUpgradeContracts: [][]string{
			{customProxy, "Core: stUSDT Proxy"},
		},
	}, ActivityMonitorDeps{
		ValidTokens: [][]string{
			{usdtAddr, "USDT"},
			{usddAddr, "USDD"},
			{tusdAddr, "TUSD"},
		},
		DeFi: &config.DeFiConfig{
			JustLend: []string{unitroller},
			BTTC:     []string{bttcProxy},
		},
	})
	t.Cleanup(monitor.Close)

	okTx := types.Transaction{
		Ret: []types.TransactionRet{{ContractRet: "SUCCESS"}},
	}

	tests := []struct {
		name        string
		log         types.Log
		wantMatched bool
		wantProxy   string
		wantLabel   string
		wantEvent   string
		wantOld     string
		wantNew     string
	}{
		{
			name: "EIP-1967 Upgraded indexed",
			log: types.Log{
				Address: usddHex20,
				Topics:  []string{topicEIP1967Upgraded, newWord},
			},
			wantMatched: true,
			wantProxy:   usddAddr,
			wantLabel:   "Token: USDD",
			wantEvent:   "Upgraded",
			wantNew:     newAddrB58,
		},
		{
			name: "EIP-1967 Upgraded non-indexed fallback with 41-prefixed address",
			log: types.Log{
				Address: customHex41,
				Topics:  []string{"0x" + strings.ToUpper(topicEIP1967Upgraded)},
				Data:    newWord,
			},
			wantMatched: true,
			wantProxy:   customProxy,
			wantLabel:   "Core: stUSDT Proxy",
			wantEvent:   "Upgraded",
			wantNew:     newAddrB58,
		},
		{
			name: "EIP-1967 AdminChanged non-indexed",
			log: types.Log{
				Address: usddHex20,
				Topics:  []string{topicEIP1967AdminChanged},
				Data:    oldWord + newWord,
			},
			wantMatched: true,
			wantProxy:   usddAddr,
			wantLabel:   "Token: USDD",
			wantEvent:   "AdminChanged",
			wantOld:     oldAddrB58,
			wantNew:     newAddrB58,
		},
		{
			name: "EIP-1967 BeaconUpgraded",
			log: types.Log{
				Address: customHex20,
				Topics:  []string{topicEIP1967BeaconUpgraded, newWord},
			},
			wantMatched: true,
			wantProxy:   customProxy,
			wantLabel:   "Core: stUSDT Proxy",
			wantEvent:   "BeaconUpgraded",
			wantNew:     newAddrB58,
		},
		{
			name: "JustLend NewImplementation",
			log: types.Log{
				Address: unitrollerHex20,
				Topics:  []string{topicNewImplementation},
				Data:    oldWord + newWord,
			},
			wantMatched: true,
			wantProxy:   unitroller,
			wantLabel:   "DeFi: justlend",
			wantEvent:   "NewImplementation",
			wantOld:     oldAddrB58,
			wantNew:     newAddrB58,
		},
		{
			name: "JustLend NewAdmin",
			log: types.Log{
				Address: unitrollerHex20,
				Topics:  []string{topicNewAdmin},
				Data:    oldWord + newWord,
			},
			wantMatched: true,
			wantProxy:   unitroller,
			wantLabel:   "DeFi: justlend",
			wantEvent:   "NewAdmin",
			wantOld:     oldAddrB58,
			wantNew:     newAddrB58,
		},
		{
			name: "JustLend NewPendingAdmin non-zero",
			log: types.Log{
				Address: unitrollerHex20,
				Topics:  []string{topicNewPendingAdmin},
				Data:    zeroWord + newWord,
			},
			wantMatched: true,
			wantProxy:   unitroller,
			wantLabel:   "DeFi: justlend",
			wantEvent:   "NewPendingAdmin",
			wantOld:     tronZeroAddress,
			wantNew:     newAddrB58,
		},
		{
			name: "JustLend NewPendingAdmin cleared to zero ignored",
			log: types.Log{
				Address: unitrollerHex20,
				Topics:  []string{topicNewPendingAdmin},
				Data:    oldWord + zeroWord,
			},
			wantMatched: false,
		},
		{
			name: "JustLend NewPendingImplementation non-zero",
			log: types.Log{
				Address: unitrollerHex20,
				Topics:  []string{topicNewPendingImplementation},
				Data:    zeroWord + newWord,
			},
			wantMatched: true,
			wantProxy:   unitroller,
			wantLabel:   "DeFi: justlend",
			wantEvent:   "NewPendingImplementation",
			wantOld:     tronZeroAddress,
			wantNew:     newAddrB58,
		},
		{
			name: "JustLend NewPendingImplementation cleared to zero ignored",
			log: types.Log{
				Address: unitrollerHex20,
				Topics:  []string{topicNewPendingImplementation},
				Data:    oldWord + zeroWord,
			},
			wantMatched: false,
		},
		{
			name: "USDT Deprecate",
			log: types.Log{
				Address: usdtHex20,
				Topics:  []string{topicDeprecate},
				Data:    newWord,
			},
			wantMatched: true,
			wantProxy:   usdtAddr,
			wantLabel:   "Token: USDT",
			wantEvent:   "Deprecate",
			wantNew:     newAddrB58,
		},
		{
			name: "TUSD ProxyOwnershipTransferred indexed",
			log: types.Log{
				Address: tusdHex20,
				Topics:  []string{topicProxyOwnershipTransferred, oldWord, newWord},
			},
			wantMatched: true,
			wantProxy:   tusdAddr,
			wantLabel:   "Token: TUSD",
			wantEvent:   "ProxyOwnershipTransferred",
			wantOld:     oldAddrB58,
			wantNew:     newAddrB58,
		},
		{
			name: "BTTC ProxyUpdated reverses (_new, _old) to Old -> New",
			log: types.Log{
				Address: bttcHex20,
				Topics:  []string{topicProxyUpdated, newWord, oldWord},
			},
			wantMatched: true,
			wantProxy:   bttcProxy,
			wantLabel:   "DeFi: bttc",
			wantEvent:   "ProxyUpdated",
			wantOld:     oldAddrB58,
			wantNew:     newAddrB58,
		},
		{
			name: "BTTC ProxyOwnerUpdate reverses (_new, _old) to Old -> New",
			log: types.Log{
				Address: bttcHex20,
				Topics:  []string{topicProxyOwnerUpdate},
				Data:    newWord + oldWord,
			},
			wantMatched: true,
			wantProxy:   bttcProxy,
			wantLabel:   "DeFi: bttc",
			wantEvent:   "ProxyOwnerUpdate",
			wantOld:     oldAddrB58,
			wantNew:     newAddrB58,
		},
		{
			name: "BTTC OwnerUpdate reverses (_new, _old) to Old -> New",
			log: types.Log{
				Address: bttcHex20,
				Topics:  []string{topicOwnerUpdate, newWord, oldWord},
			},
			wantMatched: true,
			wantProxy:   bttcProxy,
			wantLabel:   "DeFi: bttc",
			wantEvent:   "OwnerUpdate",
			wantOld:     oldAddrB58,
			wantNew:     newAddrB58,
		},
		{
			name: "unwatched contract emitting Upgraded is ignored",
			log: types.Log{
				Address: unwatchedHex20,
				Topics:  []string{topicEIP1967Upgraded, newWord},
			},
			wantMatched: false,
		},
		{
			name: "normal Transfer log on watched contract is ignored",
			log: types.Log{
				Address: usdtHex20,
				Topics:  []string{TransferTopic, oldWord, newWord},
				Data:    strings.Repeat("0", 63) + "1",
			},
			wantMatched: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			info := &types.TransactionInfo{
				ID:      "proxy-tx",
				Receipt: types.Receipt{Result: "SUCCESS"},
				Logs:    []types.Log{tc.log},
			}
			activity, ok := monitor.detectProxyUpgrades(okTx, info, 80000001, 5)
			if ok != tc.wantMatched {
				t.Fatalf("detectProxyUpgrades() = %v, want %v; activity=%#v", ok, tc.wantMatched, activity)
			}
			if !tc.wantMatched {
				return
			}
			if len(activity.Events) != 1 {
				t.Fatalf("events = %d, want 1", len(activity.Events))
			}
			ev := activity.Events[0]
			if ev.ProxyAddress != tc.wantProxy || ev.ProxyLabel != tc.wantLabel ||
				ev.EventName != tc.wantEvent || ev.OldAddress != tc.wantOld || ev.NewAddress != tc.wantNew {
				t.Fatalf("event = %#v, want proxy=%s label=%s event=%s old=%s new=%s",
					ev, tc.wantProxy, tc.wantLabel, tc.wantEvent, tc.wantOld, tc.wantNew)
			}

			msgText := slackMessageText(formatProxyUpgradeAlert(activity))
			for _, want := range []string{
				"TRON Proxy Upgrade Alert",
				tc.wantProxy,
				tc.wantEvent,
				tc.wantNew,
				"`80000001 / 5`",
				"https://tronscan.io/#/transaction/proxy-tx",
			} {
				if !strings.Contains(msgText, want) {
					t.Fatalf("Slack message missing %q:\n%s", want, msgText)
				}
			}
		})
	}
}

func TestDetectProxyUpgradesRejectsFailedTxAndAggregatesMultipleEvents(t *testing.T) {
	const (
		usddAddr   = "TXDk8mbtRbXeYuMNS83CfKPaYYT8XWv9Hz"
		unitroller = "TGjYzgCyPobsNS9n6WcbdLVR9dH7mWqFx7"
		oldAddrB58 = "TNPeeaaFB7K9cmo4uQpcU32zGK8G1NYqeL"
		newAddrB58 = "TLyqzVGLV1srkB7dToTAEqgDSfPtXRJZYH"
	)

	usddHex20, _, _ := base58ToHexAddresses(usddAddr)
	unitrollerHex20, _, _ := base58ToHexAddresses(unitroller)
	oldWord := abiAddressWord(t, oldAddrB58)
	newWord := abiAddressWord(t, newAddrB58)

	monitor := NewActivityMonitorWithDeps(&config.OnChainMonitorConfig{
		Enabled:             true,
		ProxyUpgradeEnabled: true,
	}, ActivityMonitorDeps{
		ValidTokens: [][]string{{usddAddr, "USDD"}},
		DeFi:        &config.DeFiConfig{JustLend: []string{unitroller}},
	})
	t.Cleanup(monitor.Close)

	t.Run("reverted tx does not alert", func(t *testing.T) {
		info := &types.TransactionInfo{
			ID:      "failed-upgrade",
			Result:  "FAILED",
			Receipt: types.Receipt{Result: "REVERT"},
			Logs: []types.Log{
				{Address: usddHex20, Topics: []string{topicEIP1967Upgraded, newWord}},
			},
		}
		if _, ok := monitor.detectProxyUpgrades(types.Transaction{}, info, 1, 0); ok {
			t.Fatal("failed transaction must not trigger proxy upgrade alert")
		}
	})

	t.Run("multiple events in one tx aggregate into one Slack alert with personal mention", func(t *testing.T) {
		securityMsgs := make(chan net.SlackMessage, 1)
		securitySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var msg net.SlackMessage
			if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
				t.Errorf("decode msg: %v", err)
			}
			securityMsgs <- msg
			w.WriteHeader(http.StatusOK)
		}))
		defer securitySrv.Close()

		monitor.securityWebhook = securitySrv.URL
		info := &types.TransactionInfo{
			ID:      "multi-upgrade-tx",
			Receipt: types.Receipt{Result: "SUCCESS"},
			Logs: []types.Log{
				{Address: usddHex20, Topics: []string{topicEIP1967Upgraded, newWord}},
				{Address: usddHex20, Topics: []string{topicEIP1967AdminChanged}, Data: oldWord + newWord},
				// _acceptImplementation emits both zeroed pending and NewImplementation; only NewImplementation should remain.
				{Address: unitrollerHex20, Topics: []string{topicNewPendingImplementation}, Data: oldWord + strings.Repeat("0", 64)},
				{Address: unitrollerHex20, Topics: []string{topicNewImplementation}, Data: oldWord + newWord},
			},
		}
		monitor.ReportProxyUpgrades(types.Transaction{}, info, 90000001, 4)

		msg := <-securityMsgs
		full := slackMessageText(msg)
		for _, want := range []string{
			"TRON Proxy Upgrade Alert",
			"*Matched Events*\n`3`",
			usddAddr,
			unitroller,
			"Upgraded",
			"AdminChanged",
			"NewImplementation",
			"<@U01DFGWQ2JK>",
			"https://tronscan.io/#/transaction/multi-upgrade-tx",
		} {
			if !strings.Contains(full, want) {
				t.Fatalf("multi-event Slack alert missing %q:\n%s", want, full)
			}
		}
	})

	t.Run("large batch proxy upgrade truncates cleanly on line boundary with summary footer", func(t *testing.T) {
		events := make([]proxyUpgradeEvent, 30)
		for i := range events {
			events[i] = proxyUpgradeEvent{
				ProxyAddress: unitroller,
				ProxyLabel:   fmt.Sprintf("DeFi: justlend market #%d", i+1),
				EventName:    "NewImplementation",
				OldAddress:   oldAddrB58,
				NewAddress:   newAddrB58,
			}
		}
		detail := formatMultiProxyUpgradeDetails(events, maxProxyDetailSectionSize)
		if len([]rune(detail)) > maxProxyDetailSectionSize {
			t.Fatalf("detail length = %d, exceeds %d", len([]rune(detail)), maxProxyDetailSectionSize)
		}
		if !strings.Contains(detail, "more event(s)") {
			t.Fatalf("expected remaining events footer in truncated batch detail:\n%s", detail)
		}
	})
}

func abiAddressWord(t *testing.T, base58Addr string) string {
	t.Helper()
	hex20, _, ok := base58ToHexAddresses(base58Addr)
	if !ok {
		t.Fatalf("invalid base58 address: %s", base58Addr)
	}
	return strings.Repeat("0", 24) + hex20
}
