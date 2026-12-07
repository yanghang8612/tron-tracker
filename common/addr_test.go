package common

import (
	"testing"
)

func TestTrimExchangeName(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		// Empty / punctuation-only
		{name: "", want: ""},
		{name: "   ", want: ""},
		{name: ":-.", want: ""},

		// Standard wallet & role descriptors
		{name: "Kraken:", want: "Kraken"},
		{name: "Kraken: Hot Wallet", want: "Kraken"},
		{name: "Kraken - Hot Wallet", want: "Kraken"},
		{name: "Bitpie Hot Wallet", want: "Bitpie"},
		{name: "Bitpie3", want: "Bitpie"},
		{name: "OKX Deposit Wallet", want: "Okex"},
		{name: "Okex 7", want: "Okex"},
		{name: "Binance-Hot 11", want: "Binance"},
		{name: "Binance Alpha", want: "Binance"},
		{name: "HTX-Cold 6", want: "HTX"},
		{name: "Huobi Global", want: "HTX"},
		{name: "MaskEX.Hot Wallet 15", want: "MaskEX"},
		{name: "Paribu Exchange Deposit Funder", want: "Paribu"},
		{name: "Zovix:1", want: "Zovix"},
		{name: "Upbit: Hot", want: "Upbit"},

		// Previously split exchanges now unified
		{name: "AnWin Hot Wallet 1", want: "AnWin"},
		{name: "AnWin Withdrawal 1", want: "AnWin"},
		{name: "AnWin Withdrawal 2", want: "AnWin"},
		{name: "AnWin Gas Wallet", want: "AnWin"},
		{name: "UPay", want: "UPay"},
		{name: "UPay Hot Wallet 17", want: "UPay"},
		{name: "UPay Business 13", want: "UPay"},
		{name: "UPay SG 22", want: "UPay"},
		{name: "001k.bot Hot Wallet 1", want: "001k.bot"},
		{name: "001K Bot", want: "001k.bot"},
		{name: "001k bot", want: "001k.bot"},
		{name: "MXC", want: "MEXC"},
		{name: "MXC 2", want: "MEXC"},
		{name: "MEXC", want: "MEXC"},
		{name: "EXMO", want: "EXMO"},
		{name: "Exmo.com", want: "EXMO"},
		{name: "West Wallet", want: "WestWallet"},
		{name: "WestWallet Exchange Hot Wallet", want: "WestWallet"},
		{name: "West", want: "WestWallet"},
		{name: "B.AI Deposit Wallet", want: "B.AI"},
		{name: "B.AI Deposit Wallet (old 2)", want: "B.AI"},
		{name: "AINFT Deposit Wallet", want: "B.AI"},
		{name: "SHER888", want: "VIR8"},
		{name: "VIR8 Hot Wallet 1", want: "VIR8"},
		{name: "SunX: VaultColdWallet 1", want: "SunX"},
		{name: "SunX: VaultOperator", want: "SunX"},
		{name: "LIP Issuer", want: "LIP"},
		{name: "LIP Treasury", want: "LIP"},
		{name: "AscendEX (Bitmax)", want: "AscendEX"},
		{name: "BitVenus (BVOX)", want: "BitVenus"},
		{name: "CCE Cash Cross-chain Exchange", want: "CCE Cash"},
		{name: "Multiswap Cross-chain Router", want: "Multiswap"},
		{name: "OneBullEx: Protection Fund", want: "OneBullEx"},
		{name: "TronBid Energy Marketplace", want: "TronBid"},
		{name: "TronLuckyAndWithdraw", want: "TronLucky"},
		{name: "TronLucky Energy Fee", want: "TronLucky"},

		// Regional US entities remain distinct from global counterparts
		{name: "Binance US", want: "Binance US"},
		{name: "Binance.US", want: "Binance US"},
		{name: "FTX", want: "FTX"},
		{name: "FTX US", want: "FTX US"},
		{name: "FTX.US", want: "FTX US"},

		// Protected brands & word-boundary safety
		{name: "GasFree Service Provider", want: "GasFree"},
		{name: "Oniq Gasfree Wallet", want: "Oniq Gasfree"},
		{name: "n.exchange", want: "n.exchange"},
		{name: "n.exchange Hot Wallet 1", want: "n.exchange"},
		{name: "Cobo Custody", want: "Cobo Custody"},
		{name: "XT.COM", want: "XT.COM"},
		{name: "FeeSaver", want: "FeeSaver"},
		{name: "Hotbit", want: "Hotbit"},
		{name: "BitrustExchange", want: "BitrustExchange"},
		{name: "Alpha-Hotbit", want: "Alpha-Hotbit"},
	}

	for _, tt := range tests {
		if got := TrimExchangeName(tt.name); got != tt.want {
			t.Fatalf("TrimExchangeName(%q) = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestIsSameExchange(t *testing.T) {
	samePairs := [][2]string{
		{"MXC", "MEXC"},
		{"MXC 2", "MEXC"},
		{"Huobi Global", "HTX-Cold 6"},
		{"OKX Hot Wallet 8", "Okex 3"},
		{"UPay Hot Wallet 17", "UPay SG 22"},
		{"UPay Business 13", "UPay"},
		{"AnWin Hot Wallet 1", "AnWin Withdrawal 2"},
		{"AnWin Gas Wallet", "AnWin"},
		{"001K Bot", "001k.bot Hot Wallet 1"},
		{"West Wallet", "WestWallet Exchange Hot Wallet"},
		{"Kraken", "Kraken:"},
		{"KuCoin", "Kucoin"},
		{"XT.COM", "XT.com"},
		{"EXMO", "Exmo.com"},
		{"FTX US", "FTX.US"},
		{"AINFT Deposit Wallet", "B.AI Deposit Wallet (old 2)"},
		{"SHER888", "VIR8 Hot Wallet 2"},
		{"TronLuckyAndWithdraw", "TronLucky Energy Fee"},
		{"Zovix:1", "Zovix"},
		{"Upbit: Hot", "Upbit"},
	}
	for _, p := range samePairs {
		if !IsSameExchange(p[0], p[1]) {
			t.Fatalf("IsSameExchange(%q, %q) = false, want true", p[0], p[1])
		}
	}

	diffPairs := [][2]string{
		{"", ""},
		{"", "Cobo Custody"},
		{"Binance", "Binance US"},
		{"FTX", "FTX US"},
		{"Crypto Bot", "Cryptomus"},
		{"Bitpie", "TronLucky"},
		{"GasFree", "Oniq Gasfree"},
	}
	for _, p := range diffPairs {
		if IsSameExchange(p[0], p[1]) {
			t.Fatalf("IsSameExchange(%q, %q) = true, want false", p[0], p[1])
		}
	}
}
