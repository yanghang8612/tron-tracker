package net

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"tron-tracker/config"
	"tron-tracker/database/models"

	"github.com/go-resty/resty/v2"
	"go.uber.org/zap"
)

const (
	GetChainParametersPath = "/wallet/getchainparameters"

	transferFeeRequestTimeout = 10 * time.Second
	transferFeeUserAgent      = "Go-http-client/1.1"
)

var (
	tronlinkPriceURLBase  = "https://c.tronlink.org/v1/cryptocurrency/getprice"
	coingeckoSolPriceURL  = "https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd"
	etherscanV2APIBaseURL = "https://api.etherscan.io/v2/api"
	owlracleV4APIBaseURL  = "https://api.owlracle.info/v4"

	feeHTTPClient = newTransferFeeClient()
)

func newTransferFeeClient() *resty.Client {
	return resty.New().
		SetTimeout(transferFeeRequestTimeout).
		SetHeader("User-Agent", transferFeeUserAgent).
		SetRetryCount(2).
		SetRetryWaitTime(500 * time.Millisecond).
		SetRetryMaxWaitTime(2 * time.Second).
		AddRetryCondition(func(r *resty.Response, err error) bool {
			return err != nil || (r != nil && (r.StatusCode() == http.StatusTooManyRequests || r.StatusCode() >= http.StatusInternalServerError))
		})
}

// GetTokenPriceUSD fetches spot USD price for a symbol from TronLink price API.
func GetTokenPriceUSD(token string) (float64, error) {
	url := fmt.Sprintf("%s?convert=USD&symbol=%s", tronlinkPriceURLBase, token)
	resp, err := feeHTTPClient.R().Get(url)
	if err != nil {
		return 0, fmt.Errorf("fetch %s price: %w", token, err)
	}
	if resp.IsError() {
		return 0, fmt.Errorf("fetch %s price: HTTP %d", token, resp.StatusCode())
	}

	var payload struct {
		Data map[string]struct {
			Quote struct {
				USD struct {
					Price number `json:"price"`
				} `json:"USD"`
			} `json:"quote"`
		} `json:"data"`
	}
	if err := json.Unmarshal(resp.Body(), &payload); err != nil {
		return 0, fmt.Errorf("decode %s price: %w", token, err)
	}
	entry, ok := payload.Data[token]
	if !ok || float64(entry.Quote.USD.Price) <= 0 {
		return 0, fmt.Errorf("missing or non-positive %s price", token)
	}
	return float64(entry.Quote.USD.Price), nil
}

// GetSolPriceUSD fetches SOL USD price from CoinGecko.
func GetSolPriceUSD() (float64, error) {
	resp, err := feeHTTPClient.R().Get(coingeckoSolPriceURL)
	if err != nil {
		return 0, fmt.Errorf("fetch SOL price: %w", err)
	}
	if resp.IsError() {
		return 0, fmt.Errorf("fetch SOL price: HTTP %d", resp.StatusCode())
	}

	var payload struct {
		Solana struct {
			USD float64 `json:"usd"`
		} `json:"solana"`
	}
	if err := json.Unmarshal(resp.Body(), &payload); err != nil {
		return 0, fmt.Errorf("decode SOL price: %w", err)
	}
	if payload.Solana.USD <= 0 {
		return 0, fmt.Errorf("missing or non-positive SOL price")
	}
	return payload.Solana.USD, nil
}

// GetEnergyPriceAndFactor queries TRON full_node /wallet/getchainparameters by key
// (getEnergyFee and getDynamicEnergyMaxFactor) rather than fragile array indices.
func GetEnergyPriceAndFactor() (float64, float64, error) {
	if configs == nil || strings.TrimSpace(configs.FullNode) == "" {
		return 0, 0, errors.New("full_node is not configured")
	}

	ctx, cancel := context.WithTimeout(context.Background(), transferFeeRequestTimeout)
	defer cancel()

	url := strings.TrimRight(configs.FullNode, "/") + GetChainParametersPath
	resp, err := gridClient.R().SetContext(ctx).Get(url)
	if err != nil {
		return 0, 0, fmt.Errorf("fetch chain parameters: %w", err)
	}
	if resp.IsError() {
		return 0, 0, fmt.Errorf("fetch chain parameters: HTTP %d", resp.StatusCode())
	}

	var payload struct {
		ChainParameter []struct {
			Key   string  `json:"key"`
			Value float64 `json:"value"`
		} `json:"chainParameter"`
	}
	if err := json.Unmarshal(resp.Body(), &payload); err != nil {
		return 0, 0, fmt.Errorf("decode chain parameters: %w", err)
	}

	var (
		energyPrice    float64
		factor         float64
		foundEnergyFee bool
		foundFactor    bool
	)
	for _, p := range payload.ChainParameter {
		switch p.Key {
		case "getEnergyFee":
			energyPrice = p.Value
			foundEnergyFee = true
		case "getDynamicEnergyMaxFactor":
			factor = p.Value
			foundFactor = true
		}
	}
	if !foundEnergyFee || energyPrice <= 0 {
		return 0, 0, errors.New("getEnergyFee missing or non-positive in chain parameters")
	}
	if !foundFactor || factor < 0 {
		return 0, 0, errors.New("getDynamicEnergyMaxFactor missing or negative in chain parameters")
	}
	return energyPrice, factor, nil
}

// GetGasPriceFromEtherscan fetches ProposeGasPrice (Gwei) from Etherscan API v2.
func GetGasPriceFromEtherscan(chain, apiKey string) (float64, error) {
	var chainID int
	switch chain {
	case "Ethereum":
		chainID = 1
	case "Polygon":
		chainID = 137
	default:
		return 0, fmt.Errorf("unsupported etherscan chain %q", chain)
	}
	if strings.TrimSpace(apiKey) == "" {
		return 0, fmt.Errorf("etherscan_api_key is empty for %s", chain)
	}

	url := fmt.Sprintf("%s?chainid=%d&module=gastracker&action=gasoracle&apikey=%s",
		etherscanV2APIBaseURL, chainID, apiKey)
	resp, err := feeHTTPClient.R().Get(url)
	if err != nil {
		return 0, fmt.Errorf("fetch %s gas price from etherscan: %w", chain, err)
	}
	if resp.IsError() {
		return 0, fmt.Errorf("fetch %s gas price from etherscan: HTTP %d", chain, resp.StatusCode())
	}

	var payload struct {
		Status  string          `json:"status"`
		Message string          `json:"message"`
		Result  json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(resp.Body(), &payload); err != nil {
		return 0, fmt.Errorf("decode %s etherscan response: %w", chain, err)
	}
	if payload.Status != "1" {
		return 0, fmt.Errorf("etherscan %s gasoracle error: status=%q message=%q result=%s",
			chain, payload.Status, payload.Message, strings.TrimSpace(string(payload.Result)))
	}

	var oracle struct {
		ProposeGasPrice number `json:"ProposeGasPrice"`
	}
	if err := json.Unmarshal(payload.Result, &oracle); err != nil {
		return 0, fmt.Errorf("decode %s etherscan gasoracle result: %w", chain, err)
	}
	if float64(oracle.ProposeGasPrice) <= 0 {
		return 0, fmt.Errorf("non-positive %s gas price from etherscan", chain)
	}
	return float64(oracle.ProposeGasPrice), nil
}

// GetGasPriceFromOwlracle fetches MaxFeePerGas (Gwei) at acceptance >= 0.7 from Owlracle v4.
func GetGasPriceFromOwlracle(network, apiKey string) (float64, error) {
	if strings.TrimSpace(apiKey) == "" {
		return 0, fmt.Errorf("owlracle_api_key is empty for %s", network)
	}

	url := fmt.Sprintf("%s/%s/gas?apikey=%s", owlracleV4APIBaseURL, network, apiKey)
	resp, err := feeHTTPClient.R().Get(url)
	if err != nil {
		return 0, fmt.Errorf("fetch %s gas price from owlracle: %w", network, err)
	}
	if resp.IsError() {
		return 0, fmt.Errorf("fetch %s gas price from owlracle: HTTP %d", network, resp.StatusCode())
	}

	var payload struct {
		Speeds []struct {
			Acceptance   float64 `json:"acceptance"`
			MaxFeePerGas float64 `json:"maxFeePerGas"`
		} `json:"speeds"`
	}
	if err := json.Unmarshal(resp.Body(), &payload); err != nil {
		return 0, fmt.Errorf("decode %s owlracle response: %w", network, err)
	}

	sort.SliceStable(payload.Speeds, func(i, j int) bool {
		return payload.Speeds[i].Acceptance < payload.Speeds[j].Acceptance
	})
	for _, speed := range payload.Speeds {
		if speed.Acceptance >= 0.7 && speed.MaxFeePerGas > 0 {
			return speed.MaxFeePerGas, nil
		}
	}
	return 0, fmt.Errorf("no %s owlracle gas speed with acceptance >= 0.7", network)
}

// FetchTransferFeeSnapshot samples USDT transfer fee estimates across TRON, ETH,
// BSC, Polygon, Avalanche, and Solana. Single-chain fetch errors are logged and
// left as 0 so healthy chains are still recorded; an error is returned only if
// every chain fails.
func FetchTransferFeeSnapshot(cfg *config.TransferFeeConfig) (*models.TransferFeeStatistic, error) {
	if cfg == nil {
		return nil, errors.New("transfer_fee config is nil")
	}

	stat := &models.TransferFeeStatistic{
		TrackedAt: time.Now().UTC(),
	}
	var errs []error

	// TRON
	trxPrice, trxErr := GetTokenPriceUSD("TRX")
	energyPrice, factor, energyErr := GetEnergyPriceAndFactor()
	if trxErr == nil && energyErr == nil {
		stat.TronLowPrice = trxPrice * energyPrice * (1 + factor/1e4) * 14650 / 1e6
		stat.TronHighPrice = trxPrice * energyPrice * (1 + factor/1e4) * 29650 / 1e6
	} else {
		if trxErr != nil {
			errs = append(errs, trxErr)
			zap.S().Warnf("[transfer_fee] TRON price fetch failed: %v", trxErr)
		}
		if energyErr != nil {
			errs = append(errs, energyErr)
			zap.S().Warnf("[transfer_fee] TRON energy params fetch failed: %v", energyErr)
		}
	}

	// Ethereum
	ethPrice, ethErr := GetTokenPriceUSD("ETH")
	ethGasPrice, ethGasErr := GetGasPriceFromEtherscan("Ethereum", cfg.EtherScanAPIKey)
	if ethErr == nil && ethGasErr == nil {
		stat.EthLowPrice = ethPrice * ethGasPrice * 41309 / 1e9
		stat.EthHighPrice = ethPrice * ethGasPrice * 63209 / 1e9
	} else {
		if ethErr != nil {
			errs = append(errs, ethErr)
			zap.S().Warnf("[transfer_fee] ETH price fetch failed: %v", ethErr)
		}
		if ethGasErr != nil {
			errs = append(errs, ethGasErr)
			zap.S().Warnf("[transfer_fee] ETH gas fetch failed: %v", ethGasErr)
		}
	}

	// BSC
	bnbPrice, bnbErr := GetTokenPriceUSD("BNB")
	bscGasPrice, bscGasErr := GetGasPriceFromOwlracle("bsc", cfg.OwlracleAPIKey)
	if bnbErr == nil && bscGasErr == nil {
		stat.BscLowPrice = bnbPrice * bscGasPrice * 34515 / 1e9
		stat.BscHighPrice = bnbPrice * bscGasPrice * 51627 / 1e9
	} else {
		if bnbErr != nil {
			errs = append(errs, bnbErr)
			zap.S().Warnf("[transfer_fee] BNB price fetch failed: %v", bnbErr)
		}
		if bscGasErr != nil {
			errs = append(errs, bscGasErr)
			zap.S().Warnf("[transfer_fee] BSC gas fetch failed: %v", bscGasErr)
		}
	}

	// Polygon
	polPrice, polErr := GetTokenPriceUSD("POL")
	polGasPrice, polGasErr := GetGasPriceFromEtherscan("Polygon", cfg.EtherScanAPIKey)
	if polErr == nil && polGasErr == nil {
		stat.PolygonLowPrice = polPrice * polGasPrice * 35394 / 1e9
		stat.PolygonHighPrice = polPrice * polGasPrice * 57306 / 1e9
	} else {
		if polErr != nil {
			errs = append(errs, polErr)
			zap.S().Warnf("[transfer_fee] POL price fetch failed: %v", polErr)
		}
		if polGasErr != nil {
			errs = append(errs, polGasErr)
			zap.S().Warnf("[transfer_fee] Polygon gas fetch failed: %v", polGasErr)
		}
	}

	// Avalanche
	avaxPrice, avaxErr := GetTokenPriceUSD("AVAX")
	avaxGasPrice, avaxGasErr := GetGasPriceFromOwlracle("avax", cfg.OwlracleAPIKey)
	if avaxErr == nil && avaxGasErr == nil {
		stat.AvalancheLowPrice = avaxPrice * avaxGasPrice * 44038 / 1e9
		stat.AvalancheHighPrice = avaxPrice * avaxGasPrice * 61138 / 1e9
	} else {
		if avaxErr != nil {
			errs = append(errs, avaxErr)
			zap.S().Warnf("[transfer_fee] AVAX price fetch failed: %v", avaxErr)
		}
		if avaxGasErr != nil {
			errs = append(errs, avaxGasErr)
			zap.S().Warnf("[transfer_fee] Avalanche gas fetch failed: %v", avaxGasErr)
		}
	}

	// Solana
	solPrice, solErr := GetSolPriceUSD()
	if solErr == nil {
		stat.SolanaLowPrice = solPrice * 10 * 17000 / 1e9
		stat.SolanaHighPrice = solPrice * 10 * 40000 / 1e9
	} else {
		errs = append(errs, solErr)
		zap.S().Warnf("[transfer_fee] SOL price fetch failed: %v", solErr)
	}

	if !stat.HasData() {
		return nil, fmt.Errorf("all transfer fee sources failed: %w", errors.Join(errs...))
	}
	return stat, nil
}

// FormatTransferFeeReport formats daily and weekly USDT transfer fee averages
// for the Slack fee summary message.
func FormatTransferFeeReport(dayAvg, weekAvg *models.TransferFeeStatistic) string {
	if dayAvg == nil {
		dayAvg = &models.TransferFeeStatistic{}
	}
	if weekAvg == nil {
		weekAvg = &models.TransferFeeStatistic{}
	}

	return fmt.Sprintf("USDT 日均手续费:\n"+
		"> TRON: `%.5f$` - `%.5f$`\n"+
		"> ETH: `%.5f$` - `%.5f$`\n"+
		"> BSC: `%.5f$` - `%.5f$`\n"+
		"> Polygon: `%.5f$` - `%.5f$`\n"+
		"> Avalanche: `%.5f$` - `%.5f$`\n"+
		"> Solana: `%.5f$` - `%.5f$`\n"+
		"USDT 周均手续费:\n"+
		"> TRON: `%.5f$` - `%.5f$`\n"+
		"> ETH: `%.5f$` - `%.5f$`\n"+
		"> BSC: `%.5f$` - `%.5f$`\n"+
		"> Polygon: `%.5f$` - `%.5f$`\n"+
		"> Avalanche: `%.5f$` - `%.5f$`\n"+
		"> Solana: `%.5f$` - `%.5f$`\n",
		dayAvg.TronLowPrice, dayAvg.TronHighPrice,
		dayAvg.EthLowPrice, dayAvg.EthHighPrice,
		dayAvg.BscLowPrice, dayAvg.BscHighPrice,
		dayAvg.PolygonLowPrice, dayAvg.PolygonHighPrice,
		dayAvg.AvalancheLowPrice, dayAvg.AvalancheHighPrice,
		dayAvg.SolanaLowPrice, dayAvg.SolanaHighPrice,
		weekAvg.TronLowPrice, weekAvg.TronHighPrice,
		weekAvg.EthLowPrice, weekAvg.EthHighPrice,
		weekAvg.BscLowPrice, weekAvg.BscHighPrice,
		weekAvg.PolygonLowPrice, weekAvg.PolygonHighPrice,
		weekAvg.AvalancheLowPrice, weekAvg.AvalancheHighPrice,
		weekAvg.SolanaLowPrice, weekAvg.SolanaHighPrice,
	)
}
