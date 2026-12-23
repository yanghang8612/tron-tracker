package config

import (
	"fmt"

	"github.com/BurntSushi/toml"
)

type BotConfig struct {
	InfuraToken     string   `toml:"infura_token"`
	AlertBotToken   string   `toml:"alert_bot_token"`
	TrackerBotToken string   `toml:"tracker_bot_token"`
	VolumeBotToken  string   `toml:"volume_bot_token"`
	ValidUsers      []string `toml:"valid_users"`
}

type PPTConfig struct {
	SlideID   string `toml:"slide_id"`
	VolumeID  string `toml:"volume_id"`
	RevenueID string `toml:"revenue_id"`
}

type ServerConfig struct {
	HttpPort int `toml:"http_port"`
}

type NetConfig struct {
	FullNode           string `toml:"full_node"`
	FeeNode            string `toml:"fee_node"` // deprecated: replaced by native [transfer_fee]
	TronlinkWebhook    string `toml:"tronlink_webhook"`
	WarningWebhook     string `toml:"warning_webhook"`
	NotifierWebhook    string `toml:"notifier_webhook"`
	CMCApiKey          string `toml:"cmc_api_key"`
	TronGridApiKey     string `toml:"tron_grid_api_key"`
	AlphaVantageApiKey string `toml:"alpha_vantage_api_key"`
}

type TransferFeeConfig struct {
	Enabled         bool   `toml:"enabled"`
	EtherScanAPIKey string `toml:"etherscan_api_key"`
	OwlracleAPIKey  string `toml:"owlracle_api_key"`
	SlackWebhook    string `toml:"slack_webhook"`
	ReportAtStart   bool   `toml:"report_at_start"`
}

type OnChainMonitorConfig struct {
	Enabled                   bool   `toml:"enabled"`
	SlackWebhook              string `toml:"slack_webhook"`
	SecuritySlackWebhook      string `toml:"security_slack_webhook"`
	AIOpsAppKeys              string `toml:"aiops_app_keys"`
	StakeThresholdTRX         int64  `toml:"stake_threshold_trx"`
	TRXTransferThresholdTRX   int64  `toml:"trx_transfer_threshold_trx"`
	USDTTransferThresholdUSDT int64  `toml:"usdt_transfer_threshold_usdt"`

	PermissionUpdateEnabled  bool       `toml:"permission_update_enabled"`
	PermissionWatchExchanges *bool      `toml:"permission_watch_exchanges"`
	PermissionWatchTokens    *bool      `toml:"permission_watch_tokens"`
	PermissionWatchDeFi      *bool      `toml:"permission_watch_defi"`
	PermissionWatchAddresses [][]string `toml:"permission_watch_addresses"`

	ProxyUpgradeEnabled     bool       `toml:"proxy_upgrade_enabled"`
	ProxyUpgradeWatchTokens *bool      `toml:"proxy_upgrade_watch_tokens"`
	ProxyUpgradeWatchDeFi   *bool      `toml:"proxy_upgrade_watch_defi"`
	ProxyUpgradeContracts   [][]string `toml:"proxy_upgrade_contracts"`

	DeFiFlashloanV1Enabled bool       `toml:"defi_flashloan_v1_enabled"`
	DeFiFlashloanContracts [][]string `toml:"defi_flashloan_contracts"`
	DeFiV1SwapThreshold    int        `toml:"defi_v1_swap_threshold"`
	DeFiAlertCooldownSec   int        `toml:"defi_alert_cooldown_sec"`
}

type LogConfig struct {
	Path  string `toml:"log_path"`
	File  string `toml:"log_file"`
	Level string `toml:"log_level"`
}

type DeFiConfig struct {
	SunSwapV1  []string `toml:"sunswap_v1"`
	SunSwapV2  []string `toml:"sunswap_v2"`
	SunSwapV3  []string `toml:"sunswap_v3"`
	SunPump    []string `toml:"sunpump"`
	JustLend   []string `toml:"justlend"`
	BTTC       []string `toml:"bttc"`
	USDTCasino []string `toml:"usdtcasino"`
}

type DBConfig struct {
	Host               string     `toml:"host"`
	DB                 string     `toml:"db"`
	User               string     `toml:"user"`
	Password           string     `toml:"password"`
	StartDate          string     `toml:"start_date"`
	StartNum           int        `toml:"start_num"`
	ValidTokens        [][]string `toml:"valid_tokens"`
	TxArchiveDir       string     `toml:"tx_archive_dir"`
	DuckDBBin          string     `toml:"duckdb_bin"`
	DuckDBExtensionDir string     `toml:"duckdb_extension_dir"`
}

type Config struct {
	Bot            BotConfig            `toml:"bot"`
	PPT            PPTConfig            `toml:"ppt"`
	Server         ServerConfig         `toml:"server"`
	Net            NetConfig            `toml:"net"`
	TransferFee    TransferFeeConfig    `toml:"transfer_fee"`
	OnChainMonitor OnChainMonitorConfig `toml:"onchain_monitor"`
	Log            LogConfig            `toml:"log"`
	DB             DBConfig             `toml:"database"`
	DeFi           DeFiConfig           `toml:"defi"`
}

func LoadConfig() *Config {
	return LoadConfigFrom("./config.toml")
}

func LoadConfigFrom(path string) *Config {
	var config Config
	data, err := toml.DecodeFile(path, &config)
	if err != nil {
		fmt.Println(data, err)
	}
	return &config
}
