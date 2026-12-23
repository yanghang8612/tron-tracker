package net

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tron-tracker/config"
	"tron-tracker/database/models"
)

func almostEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestGetTokenPriceUSD(t *testing.T) {
	orig := tronlinkPriceURLBase
	defer func() { tronlinkPriceURLBase = orig }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("User-Agent"); got != transferFeeUserAgent {
			t.Errorf("User-Agent = %q, want %q", got, transferFeeUserAgent)
		}
		sym := r.URL.Query().Get("symbol")
		w.Header().Set("Content-Type", "application/json")
		switch sym {
		case "TRX":
			_, _ = io.WriteString(w, `{"data":{"TRX":{"quote":{"USD":{"price":"0.283087385960935402"}}}},"status":{"error_code":0}}`)
		case "ETH":
			_, _ = io.WriteString(w, `{"data":{"ETH":{"quote":{"USD":{"price":2500.5}}}}}`)
		case "BAD":
			_, _ = io.WriteString(w, `{"data":{}}`)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	tronlinkPriceURLBase = srv.URL

	trx, err := GetTokenPriceUSD("TRX")
	if err != nil || !almostEqual(trx, 0.283087385960935402, 1e-12) {
		t.Fatalf("TRX = (%v, %v)", trx, err)
	}
	eth, err := GetTokenPriceUSD("ETH")
	if err != nil || !almostEqual(eth, 2500.5, 1e-12) {
		t.Fatalf("ETH = (%v, %v)", eth, err)
	}
	if _, err := GetTokenPriceUSD("BAD"); err == nil {
		t.Fatal("expected error for missing symbol in response")
	}
	if _, err := GetTokenPriceUSD("ERR"); err == nil {
		t.Fatal("expected error for HTTP 500")
	}
}

func TestGetSolPriceUSD(t *testing.T) {
	orig := coingeckoSolPriceURL
	defer func() { coingeckoSolPriceURL = orig }()

	var status int
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	coingeckoSolPriceURL = srv.URL

	status = http.StatusOK
	body = `{"solana":{"usd":58.82}}`
	price, err := GetSolPriceUSD()
	if err != nil || !almostEqual(price, 58.82, 1e-9) {
		t.Fatalf("SOL = (%v, %v), want 58.82", price, err)
	}

	body = `{}`
	if _, err := GetSolPriceUSD(); err == nil {
		t.Fatal("expected error for empty CoinGecko payload")
	}

	status = http.StatusForbidden
	body = `forbidden`
	if _, err := GetSolPriceUSD(); err == nil {
		t.Fatal("expected error for HTTP 403")
	}
}

func TestGetEnergyPriceAndFactor(t *testing.T) {
	origCfg := configs
	defer func() { configs = origCfg }()

	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != GetChainParametersPath {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	// Trailing slash on FullNode must still resolve cleanly and match by key, not array index.
	configs = &config.NetConfig{FullNode: srv.URL + "/"}
	body = `{"chainParameter":[
		{"key":"unrelated","value":999},
		{"key":"getDynamicEnergyMaxFactor","value":34000},
		{"key":"getEnergyFee","value":100}
	]}`
	price, factor, err := GetEnergyPriceAndFactor()
	if err != nil || price != 100 || factor != 34000 {
		t.Fatalf("got (%v, %v, %v), want (100, 34000, nil)", price, factor, err)
	}

	// Missing getEnergyFee must return error instead of panicking.
	body = `{"chainParameter":[{"key":"getDynamicEnergyMaxFactor","value":34000}]}`
	if _, _, err := GetEnergyPriceAndFactor(); err == nil {
		t.Fatal("expected error when getEnergyFee is missing")
	}
}

func TestGetGasPriceFromEtherscan(t *testing.T) {
	orig := etherscanV2APIBaseURL
	defer func() { etherscanV2APIBaseURL = orig }()

	var respBody string
	var gotChainID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotChainID = r.URL.Query().Get("chainid")
		_, _ = io.WriteString(w, respBody)
	}))
	defer srv.Close()
	etherscanV2APIBaseURL = srv.URL

	respBody = `{"status":"1","message":"OK","result":{"ProposeGasPrice":"0.069539244"}}`
	gas, err := GetGasPriceFromEtherscan("Ethereum", "testkey")
	if err != nil || gotChainID != "1" || !almostEqual(gas, 0.069539244, 1e-12) {
		t.Fatalf("Ethereum gas = (%v, %v) chainid=%s", gas, err, gotChainID)
	}

	respBody = `{"status":"1","message":"OK","result":{"ProposeGasPrice":"271.914378531"}}`
	gas, err = GetGasPriceFromEtherscan("Polygon", "testkey")
	if err != nil || gotChainID != "137" || !almostEqual(gas, 271.914378531, 1e-9) {
		t.Fatalf("Polygon gas = (%v, %v) chainid=%s", gas, err, gotChainID)
	}

	// NOTOK error returns string result; must not panic.
	respBody = `{"status":"0","message":"NOTOK","result":"Max rate limit reached"}`
	if _, err := GetGasPriceFromEtherscan("Ethereum", "testkey"); err == nil {
		t.Fatal("expected error for NOTOK etherscan response")
	}

	if _, err := GetGasPriceFromEtherscan("Ethereum", ""); err == nil {
		t.Fatal("expected error when api key is empty")
	}
}

func TestGetGasPriceFromOwlracle(t *testing.T) {
	orig := owlracleV4APIBaseURL
	defer func() { owlracleV4APIBaseURL = orig }()

	var respBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, respBody)
	}))
	defer srv.Close()
	owlracleV4APIBaseURL = srv.URL

	respBody = `{"speeds":[
		{"acceptance":1.0,"maxFeePerGas":5.0},
		{"acceptance":0.35,"maxFeePerGas":1.0},
		{"acceptance":0.9,"maxFeePerGas":3.0},
		{"acceptance":0.7,"maxFeePerGas":2.5}
	]}`
	gas, err := GetGasPriceFromOwlracle("bsc", "owlkey")
	if err != nil || !almostEqual(gas, 2.5, 1e-12) {
		t.Fatalf("got (%v, %v), want 2.5", gas, err)
	}

	respBody = `{"speeds":[{"acceptance":0.5,"maxFeePerGas":1.0}]}`
	if _, err := GetGasPriceFromOwlracle("bsc", "owlkey"); err == nil {
		t.Fatal("expected error when no speed has acceptance >= 0.7")
	}
}

func TestFetchTransferFeeSnapshot(t *testing.T) {
	origCfg := configs
	origTronlink := tronlinkPriceURLBase
	origCoingecko := coingeckoSolPriceURL
	origEtherscan := etherscanV2APIBaseURL
	origOwlracle := owlracleV4APIBaseURL
	defer func() {
		configs = origCfg
		tronlinkPriceURLBase = origTronlink
		coingeckoSolPriceURL = origCoingecko
		etherscanV2APIBaseURL = origEtherscan
		owlracleV4APIBaseURL = origOwlracle
	}()

	failETH := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == GetChainParametersPath:
			_, _ = io.WriteString(w, `{"chainParameter":[{"key":"getEnergyFee","value":100},{"key":"getDynamicEnergyMaxFactor","value":34000}]}`)
		case r.URL.Path == "/price":
			sym := r.URL.Query().Get("symbol")
			prices := map[string]string{"TRX": "0.283087385960935402", "ETH": "2000", "BNB": "600", "POL": "0.5", "AVAX": "20"}
			_, _ = fmt.Fprintf(w, `{"data":{%q:{"quote":{"USD":{"price":%q}}}}}`, sym, prices[sym])
		case r.URL.Path == "/sol":
			_, _ = io.WriteString(w, `{"solana":{"usd":58.82}}`)
		case r.URL.Path == "/etherscan":
			if r.URL.Query().Get("chainid") == "1" {
				if failETH {
					_, _ = io.WriteString(w, `{"status":"0","message":"NOTOK","result":"rate limit"}`)
					return
				}
				_, _ = io.WriteString(w, `{"status":"1","message":"OK","result":{"ProposeGasPrice":"0.1"}}`)
			} else {
				_, _ = io.WriteString(w, `{"status":"1","message":"OK","result":{"ProposeGasPrice":"200"}}`)
			}
		case r.URL.Path == "/owlracle/bsc/gas":
			_, _ = io.WriteString(w, `{"speeds":[{"acceptance":0.98,"maxFeePerGas":0.05}]}`)
		case r.URL.Path == "/owlracle/avax/gas":
			_, _ = io.WriteString(w, `{"speeds":[{"acceptance":0.8,"maxFeePerGas":25}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	configs = &config.NetConfig{FullNode: srv.URL}
	tronlinkPriceURLBase = srv.URL + "/price"
	coingeckoSolPriceURL = srv.URL + "/sol"
	etherscanV2APIBaseURL = srv.URL + "/etherscan"
	owlracleV4APIBaseURL = srv.URL + "/owlracle"

	cfg := &config.TransferFeeConfig{
		Enabled:         true,
		EtherScanAPIKey: "ekey",
		OwlracleAPIKey:  "okey",
	}

	stat, err := FetchTransferFeeSnapshot(cfg)
	if err != nil {
		t.Fatalf("FetchTransferFeeSnapshot unexpected error: %v", err)
	}
	if !almostEqual(stat.TronLowPrice, 0.283087385960935402*100*4.4*14650/1e6, 1e-12) {
		t.Errorf("TronLowPrice = %v", stat.TronLowPrice)
	}
	if !almostEqual(stat.TronHighPrice, 0.283087385960935402*100*4.4*29650/1e6, 1e-12) {
		t.Errorf("TronHighPrice = %v", stat.TronHighPrice)
	}
	if !almostEqual(stat.EthLowPrice, 2000*0.1*41309/1e9, 1e-12) {
		t.Errorf("EthLowPrice = %v", stat.EthLowPrice)
	}
	if !almostEqual(stat.BscLowPrice, 600*0.05*34515/1e9, 1e-12) {
		t.Errorf("BscLowPrice = %v", stat.BscLowPrice)
	}
	if !almostEqual(stat.PolygonLowPrice, 0.5*200*35394/1e9, 1e-12) {
		t.Errorf("PolygonLowPrice = %v", stat.PolygonLowPrice)
	}
	if !almostEqual(stat.AvalancheLowPrice, 20*25*44038/1e9, 1e-12) {
		t.Errorf("AvalancheLowPrice = %v", stat.AvalancheLowPrice)
	}
	if !almostEqual(stat.SolanaLowPrice, 58.82*10*17000/1e9, 1e-12) || !almostEqual(stat.SolanaHighPrice, 58.82*10*40000/1e9, 1e-12) {
		t.Errorf("Solana = (%v, %v)", stat.SolanaLowPrice, stat.SolanaHighPrice)
	}

	// Partial failure: ETH gas fails, other 5 chains still succeed and no top-level error.
	failETH = true
	stat, err = FetchTransferFeeSnapshot(cfg)
	if err != nil {
		t.Fatalf("partial failure should still return snapshot, got err: %v", err)
	}
	if stat.EthLowPrice != 0 || stat.EthHighPrice != 0 {
		t.Errorf("failed ETH should be 0, got (%v, %v)", stat.EthLowPrice, stat.EthHighPrice)
	}
	if stat.TronLowPrice <= 0 || stat.SolanaLowPrice <= 0 {
		t.Errorf("healthy chains should be populated, got TRON=%v SOL=%v", stat.TronLowPrice, stat.SolanaLowPrice)
	}
}

func TestFormatTransferFeeReport(t *testing.T) {
	day := &models.TransferFeeStatistic{
		TronLowPrice: 1.8, TronHighPrice: 3.6,
		EthLowPrice: 0.01, EthHighPrice: 0.015,
		BscLowPrice: 0.0007, BscHighPrice: 0.0011,
		PolygonLowPrice: 0.0005, PolygonHighPrice: 0.0009,
		AvalancheLowPrice: 0.0027, AvalancheHighPrice: 0.0038,
		SolanaLowPrice: 0.0098, SolanaHighPrice: 0.0230,
	}
	msg := FormatTransferFeeReport(day, day)
	for _, want := range []string{
		"USDT 日均手续费:",
		"USDT 周均手续费:",
		"> TRON: `1.80000$` - `3.60000$`",
		"> Polygon: `0.00050$` - `0.00090$`",
		"> Solana: `0.00980$` - `0.02300$`",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("report missing %q:\n%s", want, msg)
		}
	}
}
