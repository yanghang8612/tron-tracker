package tron

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tron-tracker/config"
	"tron-tracker/net"
	"tron-tracker/tron/types"
)

func TestDetectPermissionUpdateSourcesAndPriority(t *testing.T) {
	const (
		adminEOA    = "THPvaUhoh2Qn2y9THCZML3H815hhFhn5YC"
		justLend    = "TGjYzgCyPobsNS9n6WcbdLVR9dH7mWqFx7"
		exchangeB58 = "TNPeeaaFB7K9cmo4uQpcU32zGK8G1NYqeL"
		unwatched   = "TLyqzVGLV1srkB7dToTAEqgDSfPtXRJZYH"
	)

	_, adminHex41, ok := base58ToHexAddresses(adminEOA)
	if !ok {
		t.Fatal("failed to decode admin EOA address")
	}
	_, justLendHex41, _ := base58ToHexAddresses(justLend)
	_, exchangeHex41, _ := base58ToHexAddresses(exchangeB58)
	_, unwatchedHex41, _ := base58ToHexAddresses(unwatched)

	tr := true
	monitor := NewActivityMonitorWithDeps(&config.OnChainMonitorConfig{
		Enabled:                 true,
		PermissionUpdateEnabled: true,
		PermissionWatchDeFi:     &tr,
		PermissionWatchAddresses: [][]string{
			{adminEOA, "Core: Tether Admin EOA"},
		},
	}, ActivityMonitorDeps{
		DeFi: &config.DeFiConfig{
			JustLend: []string{justLend},
		},
		ExchangeLookup: func(addr string) (string, bool) {
			if addr == exchangeB58 {
				return "Exchange: Binance (Binance-Hot 6)", true
			}
			if addr == adminEOA {
				return "Exchange: ShouldNotOverrideExplicit", true
			}
			return "", false
		},
	})
	t.Cleanup(monitor.Close)

	t.Run("explicit watchlist takes highest priority and detects absent owner key", func(t *testing.T) {
		tx := buildPermissionUpdateTx(t, adminHex41, map[string]interface{}{
			"permission_name": "owner",
			"threshold":       2,
			"keys": []map[string]interface{}{
				{"address": exchangeHex41, "weight": 1},
				{"address": justLendHex41, "weight": 1},
			},
		}, nil, []map[string]interface{}{
			{
				"permission_name": "active0",
				"threshold":       2,
				"operations":      "7fff1fc0037e0000000000000000000000000000000000000000000000000000",
				"keys": []map[string]interface{}{
					{"address": exchangeHex41, "weight": 2},
				},
			},
		})
		info := &types.TransactionInfo{ID: "perm-tx-1"}

		activities := monitor.detectPermissionUpdates(tx, info, 70000001, 3)
		if len(activities) != 1 {
			t.Fatalf("activities = %d, want 1", len(activities))
		}
		got := activities[0]
		if got.TargetAddress != adminEOA || got.TargetLabel != "Core: Tether Admin EOA" {
			t.Fatalf("target = %s (%s), want %s (Core: Tether Admin EOA)", got.TargetAddress, got.TargetLabel, adminEOA)
		}
		if !got.OwnerKeyAbsent {
			t.Fatal("OwnerKeyAbsent = false, want true when owner address is absent from owner keys")
		}
		if got.Owner == nil || got.Owner.Threshold != 2 || len(got.Owner.Keys) != 2 {
			t.Fatalf("unexpected owner permission: %#v", got.Owner)
		}
		if len(got.Actives) != 1 || got.Actives[0].Name != "active0" {
			t.Fatalf("unexpected actives: %#v", got.Actives)
		}

		msg := slackMessageText(formatPermissionUpdateAlert(got))
		for _, want := range []string{
			"TRON Account Permission Update Alert",
			adminEOA,
			"Core: Tether Admin EOA",
			"`70000001 / 3`",
			"threshold=`2`, keys=`2`",
			"Owner address absent from new owner keys",
			"active0",
			"https://tronscan.io/#/transaction/perm-tx-1",
			"https://tronscan.io/#/address/" + adminEOA,
		} {
			if !strings.Contains(msg, want) {
				t.Fatalf("Slack message missing %q:\n%s", want, msg)
			}
		}
	})

	t.Run("exchange cache target detects owner lockout when weight < threshold", func(t *testing.T) {
		tx := buildPermissionUpdateTx(t, exchangeHex41, map[string]interface{}{
			"permission_name": "owner",
			"threshold":       2,
			"keys": []map[string]interface{}{
				{"address": exchangeHex41, "weight": 1},
				{"address": justLendHex41, "weight": 2},
			},
		}, map[string]interface{}{
			"permission_name": "witness",
			"threshold":       1,
			"keys": []map[string]interface{}{
				{"address": exchangeHex41, "weight": 1},
			},
		}, nil)
		info := &types.TransactionInfo{ID: "perm-tx-ex"}

		activities := monitor.detectPermissionUpdates(tx, info, 70000002, 1)
		if len(activities) != 1 {
			t.Fatalf("activities = %d, want 1", len(activities))
		}
		if activities[0].TargetLabel != "Exchange: Binance (Binance-Hot 6)" {
			t.Fatalf("label = %q, want exchange label", activities[0].TargetLabel)
		}
		if activities[0].OwnerKeyAbsent {
			t.Fatal("OwnerKeyAbsent = true, want false when owner key is present")
		}
		if !activities[0].OwnerBelowThreshold || activities[0].OwnerKeyWeight != 1 {
			t.Fatalf("expected OwnerBelowThreshold=true weight=1, got %#v", activities[0])
		}
		if activities[0].Witness == nil || activities[0].Witness.Threshold != 1 {
			t.Fatalf("witness = %#v, want parsed witness permission", activities[0].Witness)
		}

		msg := slackMessageText(formatPermissionUpdateAlert(activities[0]))
		if !strings.Contains(msg, "Owner key weight (`1`) below threshold (`2`)") {
			t.Fatalf("expected owner lockout warning in Slack message:\n%s", msg)
		}
	})

	t.Run("DeFi target detected when explicitly opted in", func(t *testing.T) {
		tx := buildPermissionUpdateTx(t, justLendHex41, nil, nil, nil)
		activities := monitor.detectPermissionUpdates(tx, &types.TransactionInfo{ID: "perm-tx-defi"}, 70000003, 0)
		if len(activities) != 1 || activities[0].TargetLabel != "DeFi: justlend" {
			t.Fatalf("activities = %#v, want DeFi: justlend", activities)
		}
	})

	t.Run("unwatched address ignored", func(t *testing.T) {
		tx := buildPermissionUpdateTx(t, unwatchedHex41, nil, nil, nil)
		if activities := monitor.detectPermissionUpdates(tx, &types.TransactionInfo{ID: "perm-tx-noise"}, 70000004, 0); len(activities) != 0 {
			t.Fatalf("expected unwatched address to be ignored, got %#v", activities)
		}
	})
}

func TestDetectPermissionUpdateRejectsFailedAndDefaultsExcludeContractLists(t *testing.T) {
	const targetAddr = "THPvaUhoh2Qn2y9THCZML3H815hhFhn5YC"
	const tokenAddr = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	_, targetHex41, _ := base58ToHexAddresses(targetAddr)
	_, tokenHex41, _ := base58ToHexAddresses(tokenAddr)

	monitor := NewActivityMonitorWithDeps(&config.OnChainMonitorConfig{
		Enabled:                 true,
		PermissionUpdateEnabled: true,
		PermissionWatchAddresses: [][]string{
			{targetAddr, "Admin EOA"},
		},
	}, ActivityMonitorDeps{
		ValidTokens: [][]string{{tokenAddr, "USDT"}},
		DeFi:        &config.DeFiConfig{JustLend: []string{tokenAddr}},
	})
	t.Cleanup(monitor.Close)

	baseTx := buildPermissionUpdateTx(t, targetHex41, nil, nil, nil)

	failedCases := []struct {
		name string
		tx   types.Transaction
		info *types.TransactionInfo
	}{
		{name: "nil info", tx: baseTx, info: nil},
		{name: "info result FAILED", tx: baseTx, info: &types.TransactionInfo{ID: "t1", Result: "FAILED"}},
		{name: "receipt REVERT", tx: baseTx, info: &types.TransactionInfo{ID: "t2", Receipt: types.Receipt{Result: "REVERT"}}},
		{name: "receipt unknown failure", tx: baseTx, info: &types.TransactionInfo{ID: "t3", Receipt: types.Receipt{Result: "BANDWITH_ERROR"}}},
		{
			name: "tx ret.contractRet failed",
			tx: func() types.Transaction {
				cp := baseTx
				cp.Ret = []types.TransactionRet{{ContractRet: "CONTRACT_VALIDATE_ERROR"}}
				return cp
			}(),
			info: &types.TransactionInfo{ID: "t4"},
		},
		{
			name: "tx ret.ret FAILED with DEFAULT contractRet",
			tx: func() types.Transaction {
				cp := baseTx
				cp.Ret = []types.TransactionRet{{Ret: "FAILED", ContractRet: "DEFAULT"}}
				return cp
			}(),
			info: &types.TransactionInfo{ID: "t4b"},
		},
	}

	for _, tc := range failedCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := monitor.detectPermissionUpdates(tc.tx, tc.info, 100, 1); len(got) != 0 {
				t.Fatalf("expected failed tx to be ignored, got %#v", got)
			}
		})
	}

	t.Run("tokens and defi are excluded by default unless opted in", func(t *testing.T) {
		tokenTx := buildPermissionUpdateTx(t, tokenHex41, nil, nil, nil)
		if got := monitor.detectPermissionUpdates(tokenTx, &types.TransactionInfo{ID: "t-token"}, 100, 1); len(got) != 0 {
			t.Fatalf("expected token/defi contract lists to default off for permission monitor, got %#v", got)
		}
	})

	t.Run("feature toggle disabled by default", func(t *testing.T) {
		disabled := NewActivityMonitorWithDeps(&config.OnChainMonitorConfig{
			Enabled:                  true,
			PermissionWatchAddresses: [][]string{{targetAddr, "Admin EOA"}},
		}, ActivityMonitorDeps{})
		t.Cleanup(disabled.Close)
		if got := disabled.detectPermissionUpdates(baseTx, &types.TransactionInfo{ID: "t5"}, 100, 1); len(got) != 0 {
			t.Fatalf("expected opt-in disabled monitor to ignore tx, got %#v", got)
		}
	})
}

func TestPermissionAlertSanitizesUntrustedMrkdwnAndClampsLargeWeights(t *testing.T) {
	if got := parseJSONInt64(float64(1 << 63)); got != math.MaxInt64 {
		t.Fatalf("parseJSONInt64(2^63) = %d, want MaxInt64", got)
	}
	if got := parseJSONInt64(math.NaN()); got != 0 {
		t.Fatalf("parseJSONInt64(NaN) = %d, want 0", got)
	}

	activity := permissionUpdateActivity{
		Height:        123,
		Index:         1,
		TxID:          "tx-sanitize",
		TargetAddress: "THPvaUhoh2Qn2y9THCZML3H815hhFhn5YC",
		TargetLabel:   "Exchange: <https://evil.tld|Spoof> & <!channel>",
		Actives: []permissionEntry{
			{
				Name:      "` <!channel> <https://evil.tld|Review> `",
				Threshold: 1,
				Keys:      []permissionKey{{Address: "THPvaUhoh2Qn2y9THCZML3H815hhFhn5YC", Weight: 1}},
			},
		},
	}

	msg := formatPermissionUpdateAlert(activity)
	full := slackMessageText(msg)
	if strings.Contains(full, "<!channel>") {
		t.Fatalf("untrusted <!channel> injection was not escaped:\n%s", full)
	}
	if strings.Contains(full, "<https://evil.tld|") {
		t.Fatalf("untrusted phishing link injection was not escaped:\n%s", full)
	}
	if !strings.Contains(full, "&lt;!channel&gt;") {
		t.Fatalf("expected escaped mrkdwn in output:\n%s", full)
	}
}

func TestReportPermissionUpdateRoutesToSecurityWebhookWithPersonalMention(t *testing.T) {
	const targetAddr = "THPvaUhoh2Qn2y9THCZML3H815hhFhn5YC"
	_, targetHex41, _ := base58ToHexAddresses(targetAddr)

	securityMsgs := make(chan net.SlackMessage, 1)
	securitySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg net.SlackMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode security webhook msg: %v", err)
		}
		securityMsgs <- msg
		w.WriteHeader(http.StatusOK)
	}))
	defer securitySrv.Close()

	whaleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("permission alert unexpectedly sent to general slack_webhook")
		w.WriteHeader(http.StatusOK)
	}))
	defer whaleSrv.Close()

	monitor := NewActivityMonitorWithDeps(&config.OnChainMonitorConfig{
		Enabled:                 true,
		SlackWebhook:            whaleSrv.URL,
		SecuritySlackWebhook:    securitySrv.URL,
		PermissionUpdateEnabled: true,
		PermissionWatchAddresses: [][]string{
			{targetAddr, "Admin EOA"},
		},
	}, ActivityMonitorDeps{})
	t.Cleanup(monitor.Close)

	tx := buildPermissionUpdateTx(t, targetHex41, nil, nil, nil)
	monitor.ReportPermissionUpdate(tx, &types.TransactionInfo{ID: "tx-perm-webhook"}, 12345, 2)

	msg := <-securityMsgs
	fullText := slackMessageText(msg)
	if !strings.Contains(fullText, "<@U01DFGWQ2JK>") {
		t.Fatalf("expected personal mention <@U01DFGWQ2JK> in permission alert:\n%s", fullText)
	}
	if strings.Contains(fullText, "<!channel>") {
		t.Fatalf("permission alert should not mention <!channel>:\n%s", fullText)
	}
}

func buildPermissionUpdateTx(
	t *testing.T,
	ownerHex string,
	owner map[string]interface{},
	witness map[string]interface{},
	actives []map[string]interface{},
) types.Transaction {
	t.Helper()

	value := map[string]interface{}{
		"owner_address": ownerHex,
	}
	if owner != nil {
		value["owner"] = owner
	}
	if witness != nil {
		value["witness"] = witness
	}
	if actives != nil {
		value["actives"] = actives
	}

	payload, err := json.Marshal(map[string]interface{}{
		"ret": []map[string]interface{}{{"contractRet": "SUCCESS"}},
		"raw_data": map[string]interface{}{
			"contract": []map[string]interface{}{
				{
					"type": "AccountPermissionUpdateContract",
					"parameter": map[string]interface{}{
						"value": value,
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal permission tx: %v", err)
	}

	var tx types.Transaction
	if err := json.Unmarshal(payload, &tx); err != nil {
		t.Fatalf("unmarshal permission tx: %v", err)
	}
	return tx
}
