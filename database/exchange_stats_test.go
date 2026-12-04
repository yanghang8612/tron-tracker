package database

import (
	"slices"
	"testing"
	"time"

	"tron-tracker/database/models"
)

func TestExchangeStatsAccumulatorClassification(t *testing.T) {
	store := newTestStore()
	binanceHot := addrN(10)
	okxHot := addrN(11)
	binanceCharger := addrN(20)
	okxCharger := addrN(21)
	user := addrN(30)
	provider := addrN(40)

	store.applyModel(&models.Charger{Address: binanceCharger, ExchangeName: "Binance", IsFake: false})
	store.applyModel(&models.Charger{Address: okxCharger, ExchangeName: "Okex", IsFake: false})

	exchanges := map[string]string{
		binanceHot: "Binance",
		okxHot:     "Okex",
	}
	validTokens := map[string]string{
		"TRX": "TRX",
		USDT:  "USDT",
	}

	acc := newExchangeStatsAccumulator("261129", exchanges, validTokens, store.Lookup, true)

	// 1. User -> Binance charger (USDT, >= 6 digits): Charge
	acc.add(exchangeStatsRow{
		txType: 31, name: USDT, fromAddr: user, toAddr: binanceCharger,
		amountStr: "5000000", fee: 13_000_000, energyTotal: 65000, energyFee: 13_000_000,
		energyUsage: 1000, energyOriginUsage: 500, netUsage: 345, netFee: 0, result: 1,
	})
	// 2. Binance hot -> own charger (1 sun TRX, fee >= 1 TRX): Activation (not Withdraw!)
	acc.add(exchangeStatsRow{
		txType: 1, name: "TRX", fromAddr: binanceHot, toAddr: binanceCharger,
		amountStr: "1", fee: 1_100_000, result: 1,
	})
	// 3. Binance hot -> Okex charger: Withdraw for Binance (not Activation)
	acc.add(exchangeStatsRow{
		txType: 31, name: USDT, fromAddr: binanceHot, toAddr: okxCharger,
		amountStr: "2000000", fee: 10_000_000, result: 1,
	})
	// 4. Binance charger -> Binance hot: Collect
	acc.add(exchangeStatsRow{
		txType: 31, name: USDT, fromAddr: binanceCharger, toAddr: binanceHot,
		amountStr: "5000000", fee: 6_000_000, energyTotal: 32000, energyUsage: 32000, result: 1,
	})
	// 5. Dirty "<nil>" amount to charger (length 5 < 6, fee < 1 TRX): ignored
	acc.add(exchangeStatsRow{
		txType: 1, name: "TRX", fromAddr: user, toAddr: binanceCharger,
		amountStr: "<nil>", fee: 500_000, result: 1,
	})
	// 6. Leading-zero small amount ("000001" parses to 1, len 1 < 6): Activation, not Charge
	acc.add(exchangeStatsRow{
		txType: 1, name: "TRX", fromAddr: user, toAddr: binanceCharger,
		amountStr: "000001", fee: 1_000_000, result: 1,
	})
	// 7. Invalid token ignored
	acc.add(exchangeStatsRow{
		txType: 31, name: "TSpamToken111111111111111111111111", fromAddr: user, toAddr: binanceCharger,
		amountStr: "999999999", fee: 99_000_000, result: 1,
	})
	// 8. Energy delegation (type 157, empty from_addr) to Binance charger: captured in energyProviders
	acc.add(exchangeStatsRow{
		txType: 157, ownerAddr: provider, toAddr: binanceCharger, amountStr: "500000000", result: 1,
	})
	// Failed energy delegation ignored
	acc.add(exchangeStatsRow{
		txType: 157, ownerAddr: provider, toAddr: binanceCharger, amountStr: "999999999", result: 0,
	})

	bTotal := acc.stats["Binance"]["_"]
	if bTotal == nil {
		t.Fatal("missing Binance total row")
	}
	if bTotal.ChargeTxCount != 1 || bTotal.ChargeFee != 13_000_000 || bTotal.ChargeEnergyUsage != 1500 || bTotal.ChargeAmount.String() != "5000000" {
		t.Fatalf("Binance Charge mismatch: %+v", bTotal)
	}
	if bTotal.CollectTxCount != 1 || bTotal.CollectFee != 6_000_000 || bTotal.CollectAmount.String() != "5000000" {
		t.Fatalf("Binance Collect mismatch: %+v", bTotal)
	}
	if bTotal.WithdrawTxCount != 1 || bTotal.WithdrawFee != 10_000_000 || bTotal.WithdrawAmount.String() != "2000000" {
		t.Fatalf("Binance Withdraw mismatch: %+v", bTotal)
	}
	if bTotal.ActivationTxCount != 2 || bTotal.ActivationFee != 2_100_000 {
		t.Fatalf("Binance Activation mismatch: count=%d fee=%d", bTotal.ActivationTxCount, bTotal.ActivationFee)
	}
	wantTotalFee := int64(13_000_000 + 6_000_000 + 10_000_000 + 2_100_000)
	if bTotal.TotalFee != wantTotalFee {
		t.Fatalf("Binance TotalFee=%d, want %d", bTotal.TotalFee, wantTotalFee)
	}
	if bUSDT := acc.stats["Binance"]["USDT"]; bUSDT == nil || bUSDT.ChargeTxCount != 1 || bUSDT.CollectTxCount != 1 || bUSDT.WithdrawTxCount != 1 {
		t.Fatalf("Binance USDT row mismatch: %+v", bUSDT)
	}

	providers := acc.buildEnergyProviders()
	if len(providers) != 1 || providers[0].Exchange != "Binance" || providers[0].Provider != provider ||
		providers[0].TxCount != 1 || providers[0].DelegatedAmount != "500000000" {
		t.Fatalf("energy providers mismatch: %+v", providers)
	}
}

func TestCanonicalChargerLookupNormalizesCaseAndExcludesPromotedExchanges(t *testing.T) {
	store := newTestStore()
	hot1 := addrN(10)
	promotedHot := addrN(11)
	chargerOldCase := addrN(20)
	chargerNewCase := addrN(21)
	user := addrN(30)
	provider := addrN(40)

	// Simulate mid-day case promotion ("Kucoin" -> "KuCoin") before midnight
	// refreshChargers: one charger still holds "Kucoin", another holds "KuCoin",
	// and promotedHot was previously a charger before being added to db.exchanges.
	store.applyModel(&models.Charger{Address: chargerOldCase, ExchangeName: "Kucoin", IsFake: false})
	store.applyModel(&models.Charger{Address: chargerNewCase, ExchangeName: "KuCoin", IsFake: false})
	store.applyModel(&models.Charger{Address: promotedHot, ExchangeName: "KuCoin", IsFake: false})

	exchanges := map[string]string{
		hot1:        "KuCoin",
		promotedHot: "KuCoin",
	}
	validTokens := map[string]string{"TRX": "TRX", USDT: "USDT"}

	acc := newExchangeStatsAccumulator("261129", exchanges, validTokens, store.Lookup, true)

	// Energy delegations to both old-case and new-case chargers must merge under canonical "KuCoin"
	// so MySQL utf8mb4_0900_ai_ci PK (tx_date, exchange, provider) never hits Error 1062.
	acc.add(exchangeStatsRow{txType: 157, ownerAddr: provider, toAddr: chargerOldCase, amountStr: "100", result: 1})
	acc.add(exchangeStatsRow{txType: 157, ownerAddr: provider, toAddr: chargerNewCase, amountStr: "250", result: 1})
	// Energy delegation to promotedHot must NOT be counted as a charger delegation.
	acc.add(exchangeStatsRow{txType: 157, ownerAddr: provider, toAddr: promotedHot, amountStr: "999", result: 1})

	// Activation from hot1 ("KuCoin") to chargerOldCase ("Kucoin") must count as Activation, not Withdraw.
	acc.add(exchangeStatsRow{txType: 1, name: "TRX", fromAddr: hot1, toAddr: chargerOldCase, amountStr: "1", fee: 1_100_000, result: 1})
	// User -> promotedHot must NOT count as Charge.
	acc.add(exchangeStatsRow{txType: 31, name: USDT, fromAddr: user, toAddr: promotedHot, amountStr: "5000000", fee: 6_000_000, result: 1})
	// hot1 -> promotedHot rebalance must hit Withdraw (not fall through to Charge).
	acc.add(exchangeStatsRow{txType: 31, name: USDT, fromAddr: hot1, toAddr: promotedHot, amountStr: "9000000", fee: 6_000_000, result: 1})

	if len(acc.stats) != 1 || acc.stats["KuCoin"] == nil {
		t.Fatalf("expected single canonical KuCoin key, got %v", acc.stats)
	}
	stat := acc.stats["KuCoin"]["_"]
	if stat.ActivationTxCount != 1 || stat.ActivationFee != 1_100_000 {
		t.Fatalf("case-mismatched activation mismatch: %+v", stat)
	}
	if stat.ChargeTxCount != 0 {
		t.Fatalf("promotedHot must never receive Charge counts: %+v", stat)
	}
	if stat.WithdrawTxCount != 1 {
		t.Fatalf("hot1 -> promotedHot expected Withdraw=1, got %+v", stat)
	}

	providers := acc.buildEnergyProviders()
	if len(providers) != 1 || providers[0].Exchange != "KuCoin" || providers[0].TxCount != 2 || providers[0].DelegatedAmount != "350" {
		t.Fatalf("energy providers must merge under canonical KuCoin: %+v", providers)
	}
}

func TestRollingExchangeRefreshDatesAndTrigger(t *testing.T) {
	got, err := rollingExchangeRefreshDates("261206", exchangeStatsRollingOffsets)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"261205", "261204", "261203", "261202", "261201", "261130", "261129"}
	if !slices.Equal(got, want) {
		t.Fatalf("rollingExchangeRefreshDates = %v, want %v", got, want)
	}

	// Deduplicates and skips non-positive offsets.
	deduped, err := rollingExchangeRefreshDates("261206", []int{0, -1, 1, 1, 3})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(deduped, []string{"261205", "261203"}) {
		t.Fatalf("deduped = %v, want [261205 261203]", deduped)
	}

	if _, err := rollingExchangeRefreshDates("bad", exchangeStatsRollingOffsets); err == nil {
		t.Fatal("expected error for invalid anchor date")
	}

	day := func(s string) time.Time {
		tm, _ := time.Parse("060102", s)
		return tm
	}
	if !shouldRunRollingExchangeRefresh(day("261207"), day("261206")) {
		t.Fatal("steady-state rollover (tracking = flushed + 1d) must run rolling refresh")
	}
	if shouldRunRollingExchangeRefresh(day("261210"), day("261206")) {
		t.Fatal("backlog catch-up (tracking > flushed + 1d) must defer rolling refresh until caught up")
	}
}
