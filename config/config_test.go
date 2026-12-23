package config

import (
	"testing"

	"github.com/btcsuite/btcd/btcutil/base58"
)

func TestLoadConfigFromParsesOnChainMonitorFields(t *testing.T) {
	cfg := LoadConfigFrom("../config.toml")
	if cfg == nil {
		t.Fatal("LoadConfigFrom returned nil")
	}
	mon := cfg.OnChainMonitor
	if mon.Enabled {
		t.Error("default enabled = true, want false")
	}
	if cfg.TransferFee.Enabled || cfg.TransferFee.ReportAtStart {
		t.Errorf("transfer_fee flags should default false in repo config.toml: %+v", cfg.TransferFee)
	}
	if mon.PermissionUpdateEnabled || mon.ProxyUpgradeEnabled || mon.DeFiFlashloanV1Enabled {
		t.Errorf("opt-in monitor flags should default false in repo config.toml: %+v", mon)
	}
	if mon.PermissionWatchExchanges == nil || !*mon.PermissionWatchExchanges {
		t.Errorf("permission_watch_exchanges = %v, want true", mon.PermissionWatchExchanges)
	}
	if mon.PermissionWatchTokens == nil || *mon.PermissionWatchTokens {
		t.Errorf("permission_watch_tokens = %v, want false", mon.PermissionWatchTokens)
	}
	if mon.PermissionWatchDeFi == nil || *mon.PermissionWatchDeFi {
		t.Errorf("permission_watch_defi = %v, want false", mon.PermissionWatchDeFi)
	}
	if mon.ProxyUpgradeWatchTokens == nil || !*mon.ProxyUpgradeWatchTokens {
		t.Errorf("proxy_upgrade_watch_tokens = %v, want true", mon.ProxyUpgradeWatchTokens)
	}
	if mon.ProxyUpgradeWatchDeFi == nil || !*mon.ProxyUpgradeWatchDeFi {
		t.Errorf("proxy_upgrade_watch_defi = %v, want true", mon.ProxyUpgradeWatchDeFi)
	}
	if mon.DeFiV1SwapThreshold != 8 || mon.DeFiAlertCooldownSec != 600 {
		t.Errorf("defi thresholds = (%d, %d), want (8, 600)", mon.DeFiV1SwapThreshold, mon.DeFiAlertCooldownSec)
	}
	if len(mon.DeFiFlashloanContracts) == 0 || mon.DeFiFlashloanContracts[0][0] != "TVjuTE3V5bMVdpfNhid8kD2v35T2k1u1Br" {
		t.Errorf("defi_flashloan_contracts = %#v, want SunSwap V4 PoolManager", mon.DeFiFlashloanContracts)
	}

	assertTRONAddr := func(source, addr string) {
		t.Helper()
		decoded, version, err := base58.CheckDecode(addr)
		if err != nil || version != 0x41 || len(decoded) != 20 {
			t.Errorf("%s contains invalid TRON Base58Check address %q (err=%v version=0x%x len=%d)",
				source, addr, err, version, len(decoded))
		}
	}
	for _, tok := range cfg.DB.ValidTokens {
		assertTRONAddr("database.valid_tokens:"+tok[1], tok[0])
	}
	for _, entry := range mon.DeFiFlashloanContracts {
		assertTRONAddr("onchain_monitor.defi_flashloan_contracts", entry[0])
	}
	for group, addrs := range map[string][]string{
		"defi.sunswap_v1": cfg.DeFi.SunSwapV1,
		"defi.sunswap_v2": cfg.DeFi.SunSwapV2,
		"defi.sunswap_v3": cfg.DeFi.SunSwapV3,
		"defi.sunpump":    cfg.DeFi.SunPump,
		"defi.justlend":   cfg.DeFi.JustLend,
		"defi.bttc":       cfg.DeFi.BTTC,
		"defi.usdtcasino": cfg.DeFi.USDTCasino,
	} {
		for _, addr := range addrs {
			assertTRONAddr(group, addr)
		}
	}
}
