package tron

import (
	"strings"
	"testing"

	"tron-tracker/tron/types"
)

func TestShouldSaveTRXCharger(t *testing.T) {
	cases := []struct {
		name          string
		txResult      string
		receiptResult uint8
		amount        int64
		want          bool
	}{
		{"normal > 1 TRX", "", 1, 1_000_001, true},
		{"explicit success > 1 TRX", "SUCCESS", 1, 5_000_000, true},
		{"exact 1 TRX rejected", "", 1, 1_000_000, false},
		{"dust rejected", "", 1, 1, false},
		{"failed tx result rejected", "FAILED", 1, 10_000_000, false},
		{"failed receipt result rejected", "", 14, 10_000_000, false},
	}
	for _, tc := range cases {
		if got := shouldSaveTRXCharger(tc.txResult, tc.receiptResult, tc.amount); got != tc.want {
			t.Errorf("%s: shouldSaveTRXCharger(%q, %d, %d) = %v, want %v",
				tc.name, tc.txResult, tc.receiptResult, tc.amount, got, tc.want)
		}
	}
}

func TestParseTRC20ChargerTransfer(t *testing.T) {
	const (
		usdtHex    = "a614f803b6fd780986a42c78ec9c7f77e6ded13c"
		usdtHex41  = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c"
		usdtB58    = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
		fromTopic  = "0000000000000000000000001111111111111111111111111111111111111111"
		toTopic    = "0000000000000000000000002222222222222222222222222222222222222222"
		dirtyTopic = "0000000000000000000000011111111111111111111111111111111111111111"
	)

	t.Run("positive standard amount", func(t *testing.T) {
		log := types.Log{
			Address: usdtHex,
			Topics:  []string{TransferTopic, fromTopic, toTopic},
			Data:    strings.Repeat("0", 58) + "0f4240", // 1_000_000
		}
		from, to, token, ok := parseTRC20ChargerTransfer(log)
		if !ok || token != usdtB58 || from == "" || to == "" || from == to {
			t.Fatalf("unexpected result: from=%q to=%q token=%q ok=%v", from, to, token, ok)
		}
	})

	t.Run("41-prefixed 21-byte contract address accepted", func(t *testing.T) {
		log := types.Log{
			Address: usdtHex41,
			Topics:  []string{TransferTopic, fromTopic, toTopic},
			Data:    strings.Repeat("0", 62) + "01",
		}
		_, _, token, ok := parseTRC20ChargerTransfer(log)
		if !ok || token != usdtB58 {
			t.Fatalf("expected 41-prefixed USDT address to decode to %s, got %q ok=%v", usdtB58, token, ok)
		}
	})

	t.Run("zero value transferFrom poisoning rejected", func(t *testing.T) {
		log := types.Log{
			Address: usdtHex,
			Topics:  []string{TransferTopic, fromTopic, toTopic},
			Data:    strings.Repeat("0", 64),
		}
		if _, _, _, ok := parseTRC20ChargerTransfer(log); ok {
			t.Fatal("zero-value Transfer log must be rejected")
		}
	})

	t.Run("18-decimal amount overflowing int64 accepted", func(t *testing.T) {
		// 10 * 10^18 = 0x8ac7230489e80000, whose signed int64() is negative.
		log := types.Log{
			Address: usdtHex,
			Topics:  []string{TransferTopic, fromTopic, toTopic},
			Data:    strings.Repeat("0", 48) + "8ac7230489e80000",
		}
		if _, _, _, ok := parseTRC20ChargerTransfer(log); !ok {
			t.Fatal("positive uint256 exceeding MaxInt64 must be accepted")
		}
	})

	t.Run("uint256 max accepted", func(t *testing.T) {
		log := types.Log{
			Address: usdtHex,
			Topics:  []string{TransferTopic, fromTopic, toTopic},
			Data:    strings.Repeat("f", 64),
		}
		if _, _, _, ok := parseTRC20ChargerTransfer(log); !ok {
			t.Fatal("uint256 max must be accepted")
		}
	})

	t.Run("malformed logs rejected without panic", func(t *testing.T) {
		badLogs := []types.Log{
			{Address: usdtHex, Topics: []string{TransferTopic, fromTopic, toTopic}, Data: ""},
			{Address: usdtHex, Topics: []string{TransferTopic, fromTopic, toTopic}, Data: "not-hex"},
			{Address: usdtHex, Topics: []string{TransferTopic, fromTopic, toTopic}, Data: "+1"},
			{Address: usdtHex, Topics: []string{TransferTopic, fromTopic, toTopic}, Data: strings.Repeat("0", 64) + "01"}, // > 32 bytes
			{Address: usdtHex, Topics: []string{TransferTopic, dirtyTopic, toTopic}, Data: "01"},
			{Address: usdtHex, Topics: []string{TransferTopic, "short", toTopic}, Data: "01"},
			{Address: usdtHex, Topics: []string{TransferTopic, fromTopic}, Data: "01"},
			{Address: usdtHex, Topics: []string{"deadbeef", fromTopic, toTopic}, Data: "01"},
			{Address: "", Topics: []string{TransferTopic, fromTopic, toTopic}, Data: "01"},
			{Address: "0x" + usdtHex, Topics: []string{TransferTopic, fromTopic, toTopic}, Data: "01"},
			{Address: "42" + usdtHex, Topics: []string{TransferTopic, fromTopic, toTopic}, Data: "01"},
			{Address: strings.Repeat("z", 40), Topics: []string{TransferTopic, fromTopic, toTopic}, Data: "01"},
		}
		for i, log := range badLogs {
			if _, _, _, ok := parseTRC20ChargerTransfer(log); ok {
				t.Errorf("bad log #%d should be rejected: %+v", i, log)
			}
		}
	})
}
