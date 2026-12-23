package net

import (
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"tron-tracker/config"
	"tron-tracker/database/models"
	"tron-tracker/tron/types"

	"github.com/btcsuite/btcd/btcutil/base58"
	"github.com/go-resty/resty/v2"
	"go.uber.org/zap"
)

type SlackMessage struct {
	Text   string       `json:"text"`
	Blocks []SlackBlock `json:"blocks,omitempty"`
}

type SlackBlock struct {
	Type     string            `json:"type"`
	Text     *SlackTextObject  `json:"text,omitempty"`
	Fields   []SlackTextObject `json:"fields,omitempty"`
	Elements []SlackTextObject `json:"elements,omitempty"`
}

type SlackTextObject struct {
	Type  string `json:"type"`
	Text  string `json:"text"`
	Emoji bool   `json:"emoji,omitempty"`
}

const (
	GetBlockPath                           = "/wallet/getblockbynum?num="
	GetNowBlockPath                        = "/wallet/getnowblock"
	GetAccountPath                         = "/wallet/getaccount"
	GetTransactionInfoListPath             = "/wallet/gettransactioninfobyblocknum?num="
	TriggerPath                            = "/wallet/triggerconstantcontract"
	GetDelegatedResourceAccountIndexV2Path = "/wallet/getdelegatedresourceaccountindexv2"
	GetDelegatedResourceV2Path             = "/wallet/getdelegatedresourcev2"
)

var (
	client      = resty.New()
	gridClient  = resty.New()
	slackClient = newSlackClient()
	configs     *config.NetConfig
)

const (
	slackRequestTimeout   = 10 * time.Second
	slackMaxRetryAfter    = 10 * time.Second
	slackErrorBodyMaxLen  = 300
)

func newSlackClient() *resty.Client {
	return resty.New().
		SetTimeout(slackRequestTimeout).
		SetRetryCount(2).
		SetRetryWaitTime(500 * time.Millisecond).
		SetRetryMaxWaitTime(3 * time.Second).
		AddRetryCondition(func(r *resty.Response, err error) bool {
			return err != nil || (r != nil && (r.StatusCode() == http.StatusTooManyRequests || r.StatusCode() >= http.StatusInternalServerError))
		}).
		SetRetryAfter(func(_ *resty.Client, resp *resty.Response) (time.Duration, error) {
			if resp == nil || resp.StatusCode() != http.StatusTooManyRequests {
				return 0, nil
			}
			raw := strings.TrimSpace(resp.Header().Get("Retry-After"))
			if raw == "" {
				return 0, nil
			}
			secs, err := strconv.Atoi(raw)
			if err != nil || secs <= 0 {
				return 0, nil
			}
			delay := time.Duration(secs) * time.Second
			if delay > slackMaxRetryAfter {
				delay = slackMaxRetryAfter
			}
			return delay, nil
		})
}

func Init(cfg *config.NetConfig) {
	configs = cfg
	for _, c := range []*resty.Client{client, gridClient} {
		c.SetRetryCount(3).
			SetRetryWaitTime(500 * time.Millisecond).
			SetRetryMaxWaitTime(3 * time.Second)
	}
	gridClient.SetHeader("TRON-PRO-API-KEY", configs.TronGridApiKey)
}

func ReportTronlinkStatsToSlack(msg string) {
	resp, err := client.R().SetBody(&SlackMessage{Text: msg}).Post(configs.TronlinkWebhook)
	if err != nil {
		zap.S().Error(err)
		return
	}

	zap.S().Infof("Report to slack: %s", resp)
}

func ReportToSlackWebhook(webhook, msg string) {
	ReportSlackMessageToWebhook(webhook, SlackMessage{Text: msg})
}

func ReportSlackMessageToWebhook(webhook string, msg SlackMessage) {
	_ = ReportSlackMessageToWebhookWithResult(webhook, msg)
}

func ReportSlackMessageToWebhookWithResult(webhook string, msg SlackMessage) bool {
	if webhook == "" {
		zap.S().Warn("Slack webhook is empty, skip reporting")
		return false
	}

	resp, err := slackClient.R().SetBody(&msg).Post(webhook)
	if err != nil {
		zap.S().Errorf("Report to slack failed: %v", err)
		return false
	}
	if resp.IsError() {
		body := strings.TrimSpace(resp.String())
		if len(body) > slackErrorBodyMaxLen {
			body = body[:slackErrorBodyMaxLen]
		}
		zap.S().Errorf("Report to slack returned HTTP %d: %s", resp.StatusCode(), body)
		return false
	}

	zap.S().Infof("Report to slack: %s", resp)
	return true
}

func ReportOnChainMonitorToSlack(webhook, msg string) {
	ReportOnChainMonitorMessageToSlack(webhook, SlackMessage{Text: msg})
}

const personalSlackMention = "<@U01DFGWQ2JK>"

func ReportOnChainMonitorMessageToSlack(webhook string, msg SlackMessage) {
	_ = ReportOnChainMonitorMessageToSlackWithResult(webhook, msg)
}

func ReportOnChainMonitorMessageToSlackWithResult(webhook string, msg SlackMessage) bool {
	if webhook == "" && configs != nil {
		webhook = configs.WarningWebhook
	}
	return ReportSlackMessageToWebhookWithResult(webhook, msg)
}

func ReportOnChainMonitorPersonalMessageToSlack(webhook string, msg SlackMessage) {
	_ = ReportOnChainMonitorPersonalMessageToSlackWithResult(webhook, msg)
}

func ReportOnChainMonitorPersonalMessageToSlackWithResult(webhook string, msg SlackMessage) bool {
	return ReportOnChainMonitorMessageToSlackWithResult(webhook, withSlackPersonalMention(msg))
}

func withSlackPersonalMention(msg SlackMessage) SlackMessage {
	msg.Text = strings.TrimSpace(msg.Text + " " + personalSlackMention)
	if len(msg.Blocks) > 0 {
		msg.Blocks = append(append([]SlackBlock(nil), msg.Blocks...), SlackBlock{
			Type: "section",
			Text: &SlackTextObject{Type: "mrkdwn", Text: personalSlackMention},
		})
	}
	return msg
}

func withSlackChannelMention(msg SlackMessage) SlackMessage {
	msg.Text = strings.TrimSpace(msg.Text + " <!channel>")
	msg.Blocks = append(append([]SlackBlock(nil), msg.Blocks...), SlackBlock{
		Type: "section",
		Text: &SlackTextObject{Type: "mrkdwn", Text: "<!channel>"},
	})
	return msg
}

func ReportWarningToSlack(msg string, atMe bool) {
	if atMe {
		msg += " " + personalSlackMention
	}
	ReportWarningMessageToSlack(SlackMessage{Text: msg})
}

func ReportWarningMessageToSlack(msg SlackMessage) {
	webhook := ""
	if configs != nil {
		webhook = configs.WarningWebhook
	}
	ReportSlackMessageToWebhook(webhook, msg)
}

func ReportWarningChannelMessageToSlack(msg SlackMessage) {
	ReportWarningMessageToSlack(withSlackChannelMention(msg))
}

func ReportNotificationToSlack(msg string, isWarning bool) {
	if !isWarning {
		ReportWarningToSlack(msg, false)
		return
	}

	resp, err := client.R().SetBody(&SlackMessage{Text: msg + "\nPlease check this! <!channel>"}).Post(configs.NotifierWebhook)
	if err != nil {
		zap.S().Error(err)
		return
	}

	zap.S().Infof("Report to slack: %s", resp)
}

func GetNowBlock() (*types.Block, error) {
	url := configs.FullNode + GetNowBlockPath
	var block types.Block
	_, err := gridClient.R().SetResult(&block).Get(url)
	return &block, err
}

func GetBlockByHeight(height uint) (*types.Block, error) {
	url := configs.FullNode + GetBlockPath + strconv.FormatInt(int64(height), 10)
	var block types.Block
	err := getTrackerJSON(url, &block)
	return &block, err
}

func GetTransactionInfoList(height uint) ([]*types.TransactionInfo, error) {
	// Keep the response in hex form explicitly. TronGrid returns internal
	// transaction notes as hex for both visibility modes, while visible=true
	// converts internal caller/recipient addresses to Base58. The tracker expects
	// the address fields in hex before passing them to EncodeToBase58.
	url := configs.FullNode + GetTransactionInfoListPath +
		strconv.FormatInt(int64(height), 10) + "&visible=false"
	var txInfoList = make([]*types.TransactionInfo, 0)
	err := getTrackerJSON(url, &txInfoList)
	return txInfoList, err
}

func GetTransactionIdByBlockNumAndIndex(height uint, index uint16) (string, error) {
	txInfoList, err := GetTransactionInfoList(height)
	if err != nil {
		return "", err
	}

	if int(index) >= len(txInfoList) {
		return "", fmt.Errorf("index %d out of range for block height %d", index, height)
	}

	return txInfoList[index].ID, nil
}

type triggerRequest struct {
	OwnerAddress     string `json:"owner_address"`
	ContractAddress  string `json:"contract_address"`
	FunctionSelector string `json:"function_selector"`
	Parameter        string `json:"parameter"`
	Visible          bool   `json:"visible"`
}

type triggerResponse struct {
	Result    []string `json:"constant_result"`
	RpcResult struct {
		TriggerResult bool `json:"result"`
	} `json:"result"`
}

func Trigger(addr, selector, param string) (string, error) {
	resData, err := gridClient.R().SetBody(&triggerRequest{
		OwnerAddress:     "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
		ContractAddress:  addr,
		FunctionSelector: selector,
		Parameter:        param,
		Visible:          true,
	}).Post(configs.FullNode + TriggerPath)
	if err != nil {
		zap.S().Error(err)
		return "", err
	}

	var queryRes triggerResponse
	_ = json.Unmarshal(resData.Body(), &queryRes)

	if !queryRes.RpcResult.TriggerResult {
		return "", fmt.Errorf("query failed")
	}

	if len(queryRes.Result) > 0 {
		return queryRes.Result[0], nil
	}

	return "", fmt.Errorf("no return value")
}

func GetAccountBalance(address string) (*big.Int, error) {
	resData, err := gridClient.R().SetBody(map[string]interface{}{
		"address": address,
		"visible": true,
	}).Post(configs.FullNode + GetAccountPath)
	if err != nil {
		return nil, err
	}

	var res struct {
		Balance int64 `json:"balance"`
	}
	_ = json.Unmarshal(resData.Body(), &res)
	return big.NewInt(res.Balance), nil
}

// FrozenResources holds the six raw components of an account's frozen TRX
// (in sun) needed for precise per-exchange stake accounting:
//   - Self*:         v1 self-frozen + v2 self-frozen still on this account
//   - DelegatedOut*: v1 + v2 stake this account has delegated out to others
//   - Acquired*:     v1 + v2 stake delegated to this account by others
//
// "Owned stake" of this account = Self + DelegatedOut.
// "Available stake" (java-tron getAllFrozenBalanceFor*) = Self + Acquired.
type FrozenResources struct {
	SelfBandwidth         int64
	DelegatedOutBandwidth int64
	AcquiredBandwidth     int64
	SelfEnergy            int64
	DelegatedOutEnergy    int64
	AcquiredEnergy        int64
}

// GetAccountFrozenResources returns the 6 frozen-TRX components (in sun)
// for the given address, derived from /wallet/getaccount.
func GetAccountFrozenResources(address string) (FrozenResources, error) {
	resData, err := gridClient.R().SetBody(map[string]interface{}{
		"address": address,
		"visible": true,
	}).Post(configs.FullNode + GetAccountPath)
	if err != nil {
		return FrozenResources{}, err
	}

	var res struct {
		AcquiredDelegatedFrozenBalanceForBandwidth   int64 `json:"acquired_delegated_frozen_balance_for_bandwidth"`
		AcquiredDelegatedFrozenV2BalanceForBandwidth int64 `json:"acquired_delegated_frozenV2_balance_for_bandwidth"`
		DelegatedFrozenBalanceForBandwidth           int64 `json:"delegated_frozen_balance_for_bandwidth"`
		DelegatedFrozenV2BalanceForBandwidth         int64 `json:"delegated_frozenV2_balance_for_bandwidth"`
		Frozen                                       []struct {
			FrozenBalance int64 `json:"frozen_balance"`
		} `json:"frozen"`
		FrozenV2 []struct {
			Type   string `json:"type,omitempty"`
			Amount int64  `json:"amount"`
		} `json:"frozenV2"`
		AccountResource struct {
			FrozenBalanceForEnergy struct {
				FrozenBalance int64 `json:"frozen_balance"`
			} `json:"frozen_balance_for_energy"`
			AcquiredDelegatedFrozenBalanceForEnergy   int64 `json:"acquired_delegated_frozen_balance_for_energy"`
			AcquiredDelegatedFrozenV2BalanceForEnergy int64 `json:"acquired_delegated_frozenV2_balance_for_energy"`
			DelegatedFrozenBalanceForEnergy           int64 `json:"delegated_frozen_balance_for_energy"`
			DelegatedFrozenV2BalanceForEnergy         int64 `json:"delegated_frozenV2_balance_for_energy"`
		} `json:"account_resource"`
	}
	if err := json.Unmarshal(resData.Body(), &res); err != nil {
		return FrozenResources{}, err
	}

	out := FrozenResources{
		AcquiredBandwidth: res.AcquiredDelegatedFrozenBalanceForBandwidth +
			res.AcquiredDelegatedFrozenV2BalanceForBandwidth,
		DelegatedOutBandwidth: res.DelegatedFrozenBalanceForBandwidth +
			res.DelegatedFrozenV2BalanceForBandwidth,
		SelfEnergy: res.AccountResource.FrozenBalanceForEnergy.FrozenBalance,
		AcquiredEnergy: res.AccountResource.AcquiredDelegatedFrozenBalanceForEnergy +
			res.AccountResource.AcquiredDelegatedFrozenV2BalanceForEnergy,
		DelegatedOutEnergy: res.AccountResource.DelegatedFrozenBalanceForEnergy +
			res.AccountResource.DelegatedFrozenV2BalanceForEnergy,
	}
	for _, f := range res.Frozen {
		out.SelfBandwidth += f.FrozenBalance
	}
	for _, f := range res.FrozenV2 {
		switch f.Type {
		case "", "BANDWIDTH":
			out.SelfBandwidth += f.Amount
		case "ENERGY":
			out.SelfEnergy += f.Amount
		}
	}
	return out, nil
}

// GetAccountDelegatedTo returns the list of addresses to which `address` has
// outstanding stake-2.0 delegations (the `toAccounts` field of
// /wallet/getdelegatedresourceaccountindexv2). Returns nil (not error) when
// the account has no outgoing delegations.
func GetAccountDelegatedTo(address string) ([]string, error) {
	resData, err := gridClient.R().SetBody(map[string]interface{}{
		"value":   address,
		"visible": true,
	}).Post(configs.FullNode + GetDelegatedResourceAccountIndexV2Path)
	if err != nil {
		return nil, err
	}

	var res struct {
		ToAccounts []string `json:"toAccounts"`
	}
	if err := json.Unmarshal(resData.Body(), &res); err != nil {
		return nil, err
	}
	return res.ToAccounts, nil
}

// GetDelegatedV2Amount returns the (bandwidth, energy) TRX amounts in sun
// that `from` has delegated to `to` via stake-2.0
// (/wallet/getdelegatedresourcev2). Multiple delegated_resource entries are
// summed. Note: the API field names `frozen_balance_for_bandwidth` and
// `frozen_balance_for_energy` here actually carry the *delegated* amount,
// not the source's own frozen balance.
func GetDelegatedV2Amount(from, to string) (int64, int64, error) {
	resData, err := gridClient.R().SetBody(map[string]interface{}{
		"fromAddress": from,
		"toAddress":   to,
		"visible":     true,
	}).Post(configs.FullNode + GetDelegatedResourceV2Path)
	if err != nil {
		return 0, 0, err
	}

	var res struct {
		DelegatedResource []struct {
			FrozenBalanceForBandwidth int64 `json:"frozen_balance_for_bandwidth"`
			FrozenBalanceForEnergy    int64 `json:"frozen_balance_for_energy"`
		} `json:"delegatedResource"`
	}
	if err := json.Unmarshal(resData.Body(), &res); err != nil {
		return 0, 0, err
	}

	var bw, en int64
	for _, r := range res.DelegatedResource {
		bw += r.FrozenBalanceForBandwidth
		en += r.FrozenBalanceForEnergy
	}
	return bw, en, nil
}

func GetTRC20Balance(contractAddr, ownerAddr string) (*big.Int, error) {
	decoded, _, err := base58.CheckDecode(ownerAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid address %s: %w", ownerAddr, err)
	}
	param := fmt.Sprintf("%064x", new(big.Int).SetBytes(decoded))

	result, err := Trigger(contractAddr, "balanceOf(address)", param)
	if err != nil {
		return nil, err
	}

	balance, ok := new(big.Int).SetString(result, 16)
	if !ok {
		return big.NewInt(0), nil
	}
	return balance, nil
}

type MarketPairsResponse struct {
	Data struct {
		MarketPairs []struct {
			Rank                int     `json:"rank"`
			ExchangeName        string  `json:"exchangeName"`
			MarketPair          string  `json:"marketPair"`
			MarketReputation    float64 `json:"marketReputation"`
			Price               float64 `json:"price"`
			VolumeUsd           float64 `json:"volumeUsd"`
			EffectiveLiquidity  float64 `json:"effectiveLiquidity"`
			LastUpdated         string  `json:"lastUpdated"`
			Quote               float64 `json:"quote"`
			VolumeBase          float64 `json:"volumeBase"`
			VolumeQuote         float64 `json:"volumeQuote"`
			VolumePercent       float64 `json:"volumePercent"`
			DepthUsdPositiveTwo float64 `json:"depthUsdPositiveTwo"`
			DepthUsdNegativeTwo float64 `json:"depthUsdNegativeTwo"`
		} `json:"marketPairs"`
	} `json:"data"`
}

func GetMarketPairs(token, slug string) (string, []*models.MarketPairStatistic, error) {
	resp, err := client.R().Get(fmt.Sprintf("https://api.coinmarketcap.com/data-api/v3/cryptocurrency/market-pairs/latest?slug=%s&start=1&limit=1000&category=spot&centerType=all&sort=cmc_rank_advanced&direction=desc&spotUntracked=true", slug))
	if err != nil {
		return "", nil, err
	}

	if resp.StatusCode() != 200 {
		return "", nil, fmt.Errorf("failed to get market pairs for %s: status code %d", token, resp.StatusCode())
	}

	var response MarketPairsResponse
	err = json.Unmarshal(resp.Body(), &response)
	if err != nil {
		return "", nil, err
	}

	var marketPairs = make([]*models.MarketPairStatistic, 0)

	for _, marketPair := range response.Data.MarketPairs {
		marketPairs = append(marketPairs, &models.MarketPairStatistic{
			Datetime:            time.Now().Format("021504"),
			Token:               token,
			ExchangeName:        marketPair.ExchangeName,
			Pair:                marketPair.MarketPair,
			Reputation:          marketPair.MarketReputation,
			Price:               marketPair.Price,
			Volume:              marketPair.VolumeUsd,
			Percent:             marketPair.VolumePercent,
			DepthUsdPositiveTwo: marketPair.DepthUsdPositiveTwo,
			DepthUsdNegativeTwo: marketPair.DepthUsdNegativeTwo,
		})
	}

	return string(resp.Body()), marketPairs, nil
}

type TokenListingsResponse struct {
	Data []Coin `json:"data"`
}

type Coin struct {
	ID     uint   `json:"id"`
	Symbol string `json:"symbol"`
	Quote  struct {
		USD struct {
			Price           float64 `json:"price"`
			Volume24h       float64 `json:"volume_24h"`
			VolumeChange24h float64 `json:"volume_change_24h"`
			MarketCap       float64 `json:"market_cap"`
		} `json:"USD"`
	} `json:"quote"`
}

func GetTokenListings() (string, []*models.TokenListingStatistic, error) {
	resp, err := client.R().
		SetHeader("X-CMC_PRO_API_KEY", configs.CMCApiKey).
		Get("https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest?limit=1000")
	if err != nil {
		return "", nil, err
	}

	var response TokenListingsResponse
	err = json.Unmarshal(resp.Body(), &response)
	if err != nil {
		return "", nil, err
	}

	var tokenListings = make([]*models.TokenListingStatistic, 0)
	for _, tokenListing := range response.Data {
		tokenListings = append(tokenListings, &models.TokenListingStatistic{
			Datetime:        time.Now().Format("021504"),
			CMCID:           tokenListing.ID,
			Token:           tokenListing.Symbol,
			Price:           tokenListing.Quote.USD.Price,
			Volume24H:       tokenListing.Quote.USD.Volume24h,
			VolumeChange24H: tokenListing.Quote.USD.VolumeChange24h,
			MarketCap:       tokenListing.Quote.USD.MarketCap,
		})
	}

	return string(resp.Body()), tokenListings, nil
}

func GetFees(startDate time.Time, days int) map[string]float64 {
	if configs == nil || strings.TrimSpace(configs.FeeNode) == "" {
		return nil
	}

	resp, err := client.R().Get(fmt.Sprintf("%s/transfer_fee?start_date=%s&days=%d",
		strings.TrimRight(configs.FeeNode, "/"), startDate.Format("060102"), days))

	if err != nil {
		zap.S().Error(err)
		return nil
	}

	var fees = make(map[string]float64)
	err = json.Unmarshal(resp.Body(), &fees)
	if err != nil {
		zap.S().Error(err)
		return nil
	}

	return fees
}

type USDTSupplyResponse struct {
	DataFormatted []struct {
		ID          uint        `json:"id"`
		ISO         string      `json:"iso"`
		Name        string      `json:"name"`
		BlockChains []ChainData `json:"blockChains"`
	} `json:"data_formatted"`
}

type ChainData struct {
	TotalAuthorized number `json:"totalAuthorized"`
	NotIssued       number `json:"notIssued"`
	Quarantined     number `json:"quarantined"`
	Name            string `json:"name"`
}

// Number is a custom type that can handle JSON values
// which are either numeric (e.g. 123, 45.67) or string-formatted numbers (e.g. "123", "45.67").
// Underlying storage is float64.
type number float64

// UnmarshalJSON implements the json.Unmarshaler interface.
// It tries to parse the raw data first as a JSON number; if that fails,
// it tries to parse it as a JSON string and then converts the string to float64.
func (n *number) UnmarshalJSON(data []byte) error {
	// Attempt to unmarshal as a JSON number.
	var num float64
	if err := json.Unmarshal(data, &num); err == nil {
		*n = number(num)
		return nil
	}

	// If parsing as number failed, attempt to unmarshal as a JSON string.
	var str string
	if err := json.Unmarshal(data, &str); err != nil {
		return fmt.Errorf("Number.UnmarshalJSON: unable to parse %s as number or string", string(data))
	}

	// Convert the string to float64.
	parsed, err := strconv.ParseFloat(str, 64)
	if err != nil {
		return fmt.Errorf("Number.UnmarshalJSON: failed to convert string %q to float64: %w", str, err)
	}
	*n = number(parsed)
	return nil
}

func GetUSDTSupply() ([]*models.USDTSupplyStatistic, error) {
	resp, err := client.R().Get("https://app.tether.to/transparency.json")
	if err != nil {
		return nil, err
	}

	var response USDTSupplyResponse
	err = json.Unmarshal(resp.Body(), &response)
	if err != nil {
		return nil, err
	}

	var USDTSupply = make([]*models.USDTSupplyStatistic, 0)
	for _, chainData := range response.DataFormatted {
		if chainData.ISO == "usdt" {
			for _, data := range chainData.BlockChains {
				USDTSupply = append(USDTSupply, &models.USDTSupplyStatistic{
					Datetime:        time.Now().Format("06010215"),
					Chain:           data.Name,
					TotalAuthorized: float64(data.TotalAuthorized),
					NotIssued:       float64(data.NotIssued),
					Quarantined:     float64(data.Quarantined),
				})
			}
		}
	}

	return USDTSupply, nil
}

type AlphaVantageResponse struct {
	ErrorMessage string `json:"Error Message"`
	Note         string `json:"Note"`
	Information  string `json:"Information"`
	TimeSeries   map[string]struct {
		Open   string `json:"1. open"`
		High   string `json:"2. high"`
		Low    string `json:"3. low"`
		Close  string `json:"4. close"`
		Volume string `json:"5. volume"`
	} `json:"Time Series (Daily)"`
}

const (
	alphaVantageStockSymbol       = "TRON"
	alphaVantageStockMaxAttempts  = 3
	alphaVantageStockRetryBackoff = 2 * time.Second
)

func GetStockData(date time.Time, days int) [][]interface{} {
	symbol := alphaVantageStockSymbol
	response, ok := getAlphaVantageStockData(symbol, date)
	if !ok {
		return nil
	}

	// Collect and sort dates
	dates := make([]string, 0, len(response.TimeSeries))
	for d := range response.TimeSeries {
		dates = append(dates, d)
	}
	sort.Strings(dates)

	// Filter dates up to the given date and take the last `days` entries
	endDate := date.Format("2006-01-02")
	var filtered []string
	for _, d := range dates {
		if d <= endDate {
			filtered = append(filtered, d)
		}
	}
	if len(filtered) > days {
		filtered = filtered[len(filtered)-days:]
	}

	var stockData [][]interface{}
	for _, d := range filtered {
		ts := response.TimeSeries[d]
		open, _ := strconv.ParseFloat(ts.Open, 64)
		high, _ := strconv.ParseFloat(ts.High, 64)
		low, _ := strconv.ParseFloat(ts.Low, 64)
		close, _ := strconv.ParseFloat(ts.Close, 64)
		volume, _ := strconv.ParseFloat(ts.Volume, 64)

		stockData = append(stockData, []interface{}{d[5:], open, high, low, close, volume})
	}

	return stockData
}

func getAlphaVantageStockData(symbol string, date time.Time) (*AlphaVantageResponse, bool) {
	url := fmt.Sprintf(
		"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=%s&outputsize=compact&apikey=%s",
		symbol, configs.AlphaVantageApiKey,
	)

	for attempt := 1; attempt <= alphaVantageStockMaxAttempts; attempt++ {
		resp, err := client.R().Get(url)
		if err != nil {
			zap.S().Warnf("Failed to fetch stock data for %s, attempt %d/%d: %v",
				symbol, attempt, alphaVantageStockMaxAttempts, err)
			sleepBeforeAlphaVantageRetry(symbol, attempt)
			continue
		}

		var response AlphaVantageResponse
		if err = json.Unmarshal(resp.Body(), &response); err != nil {
			body := string(resp.Body())
			if len(body) > 300 {
				body = body[:300]
			}
			zap.S().Warnf("Failed to parse stock data for %s, attempt %d/%d: %v, body=%q",
				symbol, attempt, alphaVantageStockMaxAttempts, err, body)
			sleepBeforeAlphaVantageRetry(symbol, attempt)
			continue
		}
		if response.ErrorMessage != "" {
			zap.S().Errorf("Alpha Vantage returned error for %s: %s", symbol, response.ErrorMessage)
			return nil, false
		}
		if response.Note != "" || response.Information != "" {
			zap.S().Warnf("Alpha Vantage returned notice for %s, attempt %d/%d: note=%q information=%q",
				symbol, attempt, alphaVantageStockMaxAttempts, response.Note, response.Information)
			sleepBeforeAlphaVantageRetry(symbol, attempt)
			continue
		}
		if len(response.TimeSeries) == 0 {
			zap.S().Warnf("No stock time series returned for %s before %s, attempt %d/%d",
				symbol, date.Format("2006-01-02"), attempt, alphaVantageStockMaxAttempts)
			sleepBeforeAlphaVantageRetry(symbol, attempt)
			continue
		}

		return &response, true
	}

	zap.S().Errorf("Failed to fetch valid stock data for %s after %d attempts",
		symbol, alphaVantageStockMaxAttempts)
	return nil, false
}

func sleepBeforeAlphaVantageRetry(symbol string, attempt int) {
	if attempt >= alphaVantageStockMaxAttempts {
		return
	}

	delay := time.Duration(attempt) * alphaVantageStockRetryBackoff
	zap.S().Warnf("Retrying Alpha Vantage stock data for %s in %s, next attempt %d/%d",
		symbol, delay, attempt+1, alphaVantageStockMaxAttempts)
	time.Sleep(delay)
}
