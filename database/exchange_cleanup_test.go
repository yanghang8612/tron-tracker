package database

import (
	"context"
	"testing"

	"go.uber.org/zap"

	"tron-tracker/database/models"
)

func TestResolveFalsePositiveUnfake(t *testing.T) {
	canonical := map[string]string{
		"mexc":         "MEXC",
		"cobo custody": "Cobo Custody",
		"bithumb":      "Bithumb",
		"kraken":       "Kraken",
		"kucoin":       "KuCoin",
		"xt.com":       "XT.COM",
		"bitpanda":     "BitPanda",
		"westwallet":   "WestWallet",
		"vir8":         "VIR8",
		"b.ai":         "B.AI",
		"anwin":        "AnWin",
		"tronlucky":    "TronLucky",
		"upay":         "UPay",
		"binance":      "Binance",
		"binance us":   "Binance US",
		"bitpie":       "Bitpie",
		"crypto bot":   "Crypto Bot",
		"cryptomus":    "Cryptomus",
		"zovix":        "Zovix",
		"upbit":        "Upbit",
	}

	shouldUnfake := []struct {
		cur, bk, want string
	}{
		{"MXC", "MEXC", "MEXC"},
		{"MEXC", "MEXC", "MEXC"},
		{"", "Cobo Custody", "Cobo Custody"},
		{"", "Bithumb", "Bithumb"},
		{"Binance", "", "Binance"},
		{"Kraken", "Kraken:", "Kraken"},
		{"Kucoin", "KuCoin", "KuCoin"},
		{"XT.com", "XT.COM", "XT.COM"},
		{"Bitpanda", "BitPanda", "BitPanda"},
		{"West", "WestWallet", "WestWallet"},
		{"SHER888", "VIR8", "VIR8"},
		{"AINFT", "B.AI", "B.AI"},
		{"AnWin Withdrawal", "AnWin", "AnWin"},
		{"UPay Business", "UPay SG", "UPay"},
		{"TronLuckyAndWithdraw", "TronLucky", "TronLucky"},
		{"Zovix:1", "Zovix", "Zovix"},
		{"Upbit: Hot", "Upbit", "Upbit"},
	}
	for _, tc := range shouldUnfake {
		got, ok := resolveFalsePositiveUnfake(tc.cur, tc.bk, canonical)
		if !ok || got != tc.want {
			t.Fatalf("resolveFalsePositiveUnfake(%q, %q) = (%q, %t), want (%q, true)", tc.cur, tc.bk, got, ok, tc.want)
		}
	}

	mustKeepFake := [][2]string{
		{"Bitpie", "TronLucky"},
		{"Binance", "Binance US"},
		{"Crypto Bot", "Cryptomus"},
		{"", ""},
		{"Binance", "TMuA6YqfCeX8EhbfYEg5y7S4DqzSJireY9"}, // real TRON addr backup
		{"", "UnknownExchangeNotInTable"},
	}
	for _, pair := range mustKeepFake {
		if got, ok := resolveFalsePositiveUnfake(pair[0], pair[1], canonical); ok {
			t.Fatalf("resolveFalsePositiveUnfake(%q, %q) unexpectedly unfaked as %q", pair[0], pair[1], got)
		}
	}
}

func TestPreferCanonicalExchangeNameDeterministic(t *testing.T) {
	if !preferCanonicalExchangeName("KuCoin", "Kucoin") {
		t.Fatal("expected KuCoin > Kucoin")
	}
	if !preferCanonicalExchangeName("XT.COM", "XT.com") {
		t.Fatal("expected XT.COM > XT.com")
	}
	// Equal uppercase count breaks ties lexicographically regardless of call order.
	if !preferCanonicalExchangeName("Abc", "aBc") {
		t.Fatal("expected Abc < aBc tie-break")
	}
	if preferCanonicalExchangeName("aBc", "Abc") {
		t.Fatal("tie-break must be antisymmetric")
	}
}

func TestNewCanonicalChargerLookupNormalizesAliasesAndSkipsEmpty(t *testing.T) {
	exchanges := map[string]string{
		"TExUPay":  "UPay",
		"TExAnWin": "AnWin",
		"TExEmpty": "",
		"TExBot":   "001k.bot",
	}
	rawData := map[string]string{
		"TChUPayBiz": "UPay Business",
		"TChUPaySG":  "UPay SG",
		"TChAnWinW":  "AnWin Withdrawal",
		"TChBot":     "001K Bot",
		"TChEmpty":   "",
		"TExUPay":    "UPay", // promoted exchange address must be excluded
	}
	lookup := newCanonicalChargerLookup(exchanges, func(addr string) (string, bool) {
		v, ok := rawData[addr]
		return v, ok
	})

	for addr, want := range map[string]string{
		"TChUPayBiz": "UPay",
		"TChUPaySG":  "UPay",
		"TChAnWinW":  "AnWin",
		"TChBot":     "001k.bot",
	} {
		got, ok := lookup(addr)
		if !ok || got != want {
			t.Fatalf("lookup(%s) = (%q, %t), want (%q, true)", addr, got, ok, want)
		}
	}
	if got, ok := lookup("TChEmpty"); ok || got != "" {
		t.Fatalf("empty charger name must be excluded, got (%q, %t)", got, ok)
	}
	if got, ok := lookup("TExUPay"); ok || got != "" {
		t.Fatalf("promoted exchange address must be excluded, got (%q, %t)", got, ok)
	}
}

func cleanupTestAddr(seed byte) string {
	var key [20]byte
	key[0] = 0x42
	key[19] = seed
	return encodeAddr(key)
}

func TestExchangeCleanupDryRunAndApplyWithNoBackupsTable(t *testing.T) {
	// Ensure empty-name guard in ApplyCharge and Lookup works cleanly in unit mode.
	store := NewChargerStore(nil, zap.NewNop().Sugar())
	chAddr := cleanupTestAddr(40)
	emptyHot := cleanupTestAddr(41)
	realHot := cleanupTestAddr(42)

	// Empty-name exchange must never create a charger or poison an existing one.
	store.ApplyCharge(chAddr, emptyHot, true, "")
	if store.Len() != 0 {
		t.Fatalf("empty-name exchange created charger: len=%d", store.Len())
	}

	store.ApplyCharge(chAddr, realHot, true, "Cobo Custody")
	store.ApplyCharge(chAddr, emptyHot, true, "")
	if ex, ok := store.Lookup(chAddr); !ok || ex != "Cobo Custody" {
		t.Fatalf("empty-name exchange poisoned charger: got (%q, %t)", ex, ok)
	}

	// Same-exchange alias updates (UPay -> UPay SG -> UPay Business) must stay valid.
	upayCh := cleanupTestAddr(43)
	store.ApplyCharge(upayCh, cleanupTestAddr(44), true, "UPay")
	store.ApplyCharge(upayCh, cleanupTestAddr(45), true, "UPay SG")
	store.ApplyCharge(upayCh, cleanupTestAddr(46), true, "UPay Business")
	if ex, ok := store.Lookup(upayCh); !ok || ex == "" {
		t.Fatalf("UPay alias split poisoned charger: got (%q, %t)", ex, ok)
	}

	// Regional US entity must remain distinct from global Binance.
	usCh := cleanupTestAddr(47)
	store.ApplyCharge(usCh, cleanupTestAddr(48), true, "Binance")
	store.ApplyCharge(usCh, cleanupTestAddr(49), true, "Binance US")
	if _, ok := store.Lookup(usCh); ok {
		t.Fatal("Binance and Binance US must remain distinct exchanges")
	}

	_ = context.Background()
	_ = models.Exchange{}
}

func TestCountedWeekDriftGuardAndHelpers(t *testing.T) {
	// Zero-padded ISO week format.
	if got := generateWeek("260101"); got != "202601" {
		t.Fatalf("generateWeek(260101) = %q, want 202601", got)
	}
	if got := generateWeek("261207"); got != "202650" {
		t.Fatalf("generateWeek(261207) = %q, want 202650", got)
	}

	// Production drift case: countedDate=261206 (Sun), countedWeek drifted to 261221.
	if got, changed := clampFutureCountedWeek("261221", "261206"); !changed || got != "261207" {
		t.Fatalf("clampFutureCountedWeek(261221, 261206) = (%q, %t), want (261207, true)", got, changed)
	}
	// Mid-week Wednesday 261209: current week started 261207, so 261207 must not be clamped.
	if got, changed := clampFutureCountedWeek("261207", "261209"); changed || got != "261207" {
		t.Fatalf("clampFutureCountedWeek(261207, 261209) = (%q, %t), want (261207, false)", got, changed)
	}
	// Mid-week Wednesday 261209 with future drift 261214 clamps back to 261207.
	if got, changed := clampFutureCountedWeek("261214", "261209"); !changed || got != "261207" {
		t.Fatalf("clampFutureCountedWeek(261214, 261209) = (%q, %t), want (261207, true)", got, changed)
	}
	// Behind by 1 week (261130 on 261206) is NOT clamped — allowed to catch up.
	if got, changed := clampFutureCountedWeek("261130", "261206"); changed || got != "261130" {
		t.Fatalf("clampFutureCountedWeek(261130, 261206) = (%q, %t), want (261130, false)", got, changed)
	}

	// Trigger gating: only fires once the week's Sunday <= countedDate.
	if _, ok := nextCountableWeekStart("261207", "261212"); ok {
		t.Fatal("week 261207..261213 must not trigger on Saturday 261212")
	}
	if start, ok := nextCountableWeekStart("261207", "261213"); !ok || start != "261207" {
		t.Fatalf("week 261207..261213 should trigger on Sunday 261213, got (%q, %t)", start, ok)
	}
	if _, ok := nextCountableWeekStart("261221", "261206"); ok {
		t.Fatal("future drifted week 261221 must never trigger on 261206")
	}
}
