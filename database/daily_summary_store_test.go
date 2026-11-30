package database

import (
	"fmt"
	"strings"
	"testing"

	"tron-tracker/database/models"
)

func TestDailyTxSummaryBuilder(t *testing.T) {
	store := newTestStore()
	okxCharger := addrN(1)
	fakeCharger := addrN(2)
	nonCharger := addrN(3)

	store.applyModel(&models.Charger{ID: 1, Address: okxCharger, ExchangeName: "OKX", IsFake: false})
	store.applyModel(&models.Charger{ID: 2, Address: fakeCharger, ExchangeName: "OKX", IsFake: true})

	b := newDailyTxSummaryBuilder(store.Lookup)

	// Synthesized transfer row (255) excluded from type_fee, token buckets, etc.
	b.addTx(models.TransferType, USDT, "owner1", "owner1", "to1", "1000000", 500, 0, 0, 1)

	// Failed type 1: counted in type_fee, NOT counted in trxTransferCount/trxAmount.
	b.addTx(1, "TRX", "owner1", "owner1", "to1", "500000", 1000, 0, 0, 0)
	// Successful type 1 (including dirty amount): counted in type_fee and trxTransferCount.
	b.addTx(1, "TRX", "owner1", "owner1", "to1", "2500000", 200, 0, 0, 1)
	b.addTx(1, "TRX", "owner1", "owner1", "to1", "<nil>", 100, 0, 0, 1)

	// Token transfers (31 and 131): only from_addr != "" && result == 1 enter buckets.
	b.addTx(31, USDT, "owner1", "from1", "to1", "1000000", 100, 5000, 200, 1)             // len 7
	b.addTx(131, USDT, "owner2", "from2", "to2", "9999999", 50, 3000, 100, 1)             // len 7
	b.addTx(31, USDT, "owner3", "", "to3", "1000000", 70, 1000, 0, 1)                     // empty from_addr -> excluded from bucket
	b.addTx(31, USDT, "owner4", "from4", "to4", "1000000", 80, 1000, 0, 0)                // failed -> excluded from bucket
	b.addTx(31, USDT, "owner5", "from5", "to5", strings.Repeat("9", 66), 10, 400, 50, 1)  // len 66, amount clamped to 0

	// Energy delegations (157): only result == 1 to non-fake charger.
	b.addTx(157, "", "provA", "provA", okxCharger, "1200", 0, 0, 0, 1)
	b.addTx(157, "", "provA", "provA", okxCharger, "800", 0, 0, 0, 1)
	b.addTx(157, "", "provA", "provA", okxCharger, "9999", 0, 0, 0, 0)  // failed -> excluded
	b.addTx(157, "", "provA", "provA", fakeCharger, "9999", 0, 0, 0, 1) // fake -> excluded
	b.addTx(157, "", "provA", "provA", nonCharger, "9999", 0, 0, 0, 1)  // non-charger -> excluded

	const date = "261129"
	typeFees := b.buildTypeFeeStats(date)
	gotType := map[uint8]models.DailyTypeFeeStat{}
	for _, tf := range typeFees {
		if tf.TxType == models.TransferType {
			t.Fatalf("type 255 must be excluded from type_fee_stats")
		}
		gotType[tf.TxType] = tf
	}
	if gotType[1].TxCount != 3 || gotType[1].Fee != 1300 {
		t.Fatalf("type 1 = %+v, want count=3 fee=1300", gotType[1])
	}
	if gotType[31].TxCount != 4 || gotType[31].Fee != 260 {
		t.Fatalf("type 31 = %+v, want count=4 fee=260", gotType[31])
	}
	if gotType[131].TxCount != 1 || gotType[131].Fee != 50 {
		t.Fatalf("type 131 = %+v, want count=1 fee=50", gotType[131])
	}
	if gotType[157].TxCount != 5 || gotType[157].Fee != 0 {
		t.Fatalf("type 157 = %+v, want count=5 fee=0", gotType[157])
	}

	if b.trxTransferCount != 2 || b.trxAmount.String() != "2500000" {
		t.Fatalf("trx = (%d, %s), want (2, 2500000)", b.trxTransferCount, b.trxAmount.String())
	}

	buckets := b.buildTokenBuckets(date)
	if len(buckets) != 2 {
		t.Fatalf("buckets len=%d, want 2: %+v", len(buckets), buckets)
	}
	if buckets[0].DigitLen != 7 || buckets[0].TxCount != 2 || buckets[0].Fee != 150 ||
		buckets[0].StakeEnergy != 8300 || buckets[0].Amount != "10999999" {
		t.Fatalf("bucket[0] = %+v", buckets[0])
	}
	if buckets[1].DigitLen != 66 || buckets[1].TxCount != 1 || buckets[1].Fee != 10 ||
		buckets[1].StakeEnergy != 450 || buckets[1].Amount != "0" {
		t.Fatalf("bucket[1] = %+v", buckets[1])
	}

	providers := b.buildEnergyProviders(date)
	if len(providers) != 1 || providers[0].Exchange != "OKX" || providers[0].Provider != "provA" ||
		providers[0].TxCount != 2 || providers[0].DelegatedAmount != "2000" {
		t.Fatalf("providers = %+v", providers)
	}
}

func TestDailyAddrSummaryBuilderAndTopNHeap(t *testing.T) {
	store := newTestStore()
	c1 := addrN(10)
	fake := addrN(11)
	store.applyModel(&models.Charger{ID: 1, Address: c1, ExchangeName: "Binance", IsFake: false})
	store.applyModel(&models.Charger{ID: 2, Address: fake, ExchangeName: "Binance", IsFake: true})

	const date = "261129"
	// Use topLimit=3 to test eviction, tie-breaking, and zero exclusion.
	b := newDailyAddrSummaryBuilder(date, 3, store.Lookup)

	// 4 from rows (even count): txTotals [10, 5, 2, 1] -> lower median index (4-1)/2 = 1 -> 2.
	b.addFrom(addrStatRow{address: c1, fee: 100, txTotal: 10, trxTotal: 4, delegateTotal: 0})
	b.addFrom(addrStatRow{address: fake, fee: 300, txTotal: 5, trxTotal: 1, delegateTotal: 7})
	b.addFrom(addrStatRow{address: "addrZ", fee: 200, txTotal: 2, trxTotal: 2})
	b.addFrom(addrStatRow{address: "addrA", fee: 200, txTotal: 1, trxTotal: 3})

	// 2 to rows.
	b.addTo(addrStatRow{address: "to1", fee: 50, txTotal: 8, usdtTotal: 6})
	b.addTo(addrStatRow{address: "to2", fee: 90, txTotal: 4, usdtTotal: 2})

	if b.fromAddrCount != 4 {
		t.Fatalf("fromAddrCount=%d, want 4", b.fromAddrCount)
	}
	if got := b.addrTxMedian(); got != 2 {
		t.Fatalf("even median=%d, want 2", got)
	}
	if b.chargerActiveCount != 1 {
		t.Fatalf("chargerActiveCount=%d, want 1 (fake excluded)", b.chargerActiveCount)
	}
	if b.fromTotal.Fee != 800 || b.fromTotal.TxTotal != 18 || b.fromTotal.TRXTotal != 10 {
		t.Fatalf("fromTotal=%+v", b.fromTotal)
	}
	if b.toTotal.Fee != 140 || b.toTotal.TxTotal != 12 || b.toTotal.USDTTotal != 8 {
		t.Fatalf("toTotal=%+v", b.toTotal)
	}

	// Odd count check: add a 5th row with txTotal=9 -> sorted [1, 2, 5, 9, 10], median index 2 -> 5.
	b.addFrom(addrStatRow{address: "addrB", fee: 50, txTotal: 9})
	if got := b.addrTxMedian(); got != 5 {
		t.Fatalf("odd median=%d, want 5", got)
	}

	// Verify top-3 heap ordering for (from, fee): 300(fake), 200(addrA), 200(addrZ) — tie breaks addrA < addrZ.
	topFee := b.fromHeaps["fee"].sortedRows(date, "from", "fee")
	if len(topFee) != 3 {
		t.Fatalf("topFee len=%d, want 3", len(topFee))
	}
	wantAddrs := []string{fake, "addrA", "addrZ"}
	wantVals := []int64{300, 200, 200}
	for i := range wantAddrs {
		if topFee[i].RankNum != uint16(i+1) || topFee[i].Address != wantAddrs[i] || topFee[i].Value != wantVals[i] {
			t.Fatalf("rank %d: got %+v, want addr=%s val=%d", i+1, topFee[i], wantAddrs[i], wantVals[i])
		}
	}

	// Verify zero-value rows are excluded: delegate_total only has 1 positive row.
	topDel := b.fromHeaps["delegate_total"].sortedRows(date, "from", "delegate_total")
	if len(topDel) != 1 || topDel[0].Address != fake || topDel[0].Value != 7 {
		t.Fatalf("topDel = %+v, want single row (fake, 7)", topDel)
	}

	// Tie-break stress: insert 10 equal-value items into capacity-3 heap; lowest 3 lexicographic addresses must survive.
	h := newTopNMinHeap(3)
	for i := 9; i >= 0; i-- {
		h.add(fmt.Sprintf("addr%02d", i), 42)
	}
	rows := h.sortedRows(date, "from", "fee")
	for i, want := range []string{"addr00", "addr01", "addr02"} {
		if rows[i].Address != want {
			t.Fatalf("tie-break rank %d = %s, want %s", i+1, rows[i].Address, want)
		}
	}
}

func TestShouldDropDelegateAmountIndex(t *testing.T) {
	if !shouldDropDelegateAmountIndex("261001", "261031", false) {
		t.Fatal("before cutoff must drop")
	}
	if !shouldDropDelegateAmountIndex("261129", "261031", true) {
		t.Fatal("finalized in resource_transaction_days must drop even inside cutoff")
	}
	if shouldDropDelegateAmountIndex("261130", "261031", false) {
		t.Fatal("unfinalized inside cutoff must be kept")
	}
}

func TestAddUserStatMetricAndMerge(t *testing.T) {
	resultMap := make(map[string]*models.UserStatistic)
	rows := []models.DailyAddressTopN{
		{TxDate: "261123", Address: "TAddr1", Metric: "fee", Value: 100},
		{TxDate: "261124", Address: "TAddr1", Metric: "fee", Value: 250},
		{TxDate: "261125", Address: "TAddr2", Metric: "fee", Value: 50},
	}
	for _, r := range rows {
		existing, ok := resultMap[r.Address]
		if !ok {
			existing = models.NewUserStatistic(r.Address)
			resultMap[r.Address] = existing
		}
		addUserStatMetric(existing, r.Metric, r.Value)
	}
	// Merging a fallback day row into an accumulated summary row must not panic.
	fallback := models.NewUserStatistic("TAddr1")
	fallback.Fee = 40
	resultMap["TAddr1"].Merge(fallback)

	if resultMap["TAddr1"].Fee != 390 {
		t.Fatalf("TAddr1 fee=%d, want 390", resultMap["TAddr1"].Fee)
	}
	if resultMap["TAddr2"].Fee != 50 {
		t.Fatalf("TAddr2 fee=%d, want 50", resultMap["TAddr2"].Fee)
	}
}

func TestTokenLookupCaseInsensitiveAndShouldDropFromStatsIndex(t *testing.T) {
	rdb := &RawDB{
		validTokens: map[string]string{
			"TRX":                                "TRX",
			"TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t": "USDT",
			"TU3kjFuhtEo42tsCBtfYUAZxoqQ4yuSLQ5": "sTRX",
			"TXJgMdjVX5dKiQaUi9QobwNxtSQaFqccvd": "jUSDT",
		},
	}
	if got := rdb.GetTokenAddress("strx"); got != "TU3kjFuhtEo42tsCBtfYUAZxoqQ4yuSLQ5" {
		t.Fatalf("GetTokenAddress(strx) = %q", got)
	}
	if got := rdb.GetTokenAddress("JUSDT"); got != "TXJgMdjVX5dKiQaUi9QobwNxtSQaFqccvd" {
		t.Fatalf("GetTokenAddress(JUSDT) = %q", got)
	}
	if got := rdb.GetTokenName("strx"); got != "sTRX" {
		t.Fatalf("GetTokenName(strx) = %q", got)
	}
	if !rdb.isValidToken("TRX") || rdb.isValidToken("TSpam") {
		t.Fatal("isValidToken mismatch")
	}

	if !shouldDropFromStatsIndex("idx_energy_total", "261129", "261031", true) {
		t.Fatal("idx_energy_total must drop when summaryDone=true")
	}
	if shouldDropFromStatsIndex("idx_energy_total", "261129", "261031", false) {
		t.Fatal("idx_energy_total must stay when in-window and summaryDone=false")
	}
	if shouldDropFromStatsIndex("idx_fee_addr", "261129", "261031", true) {
		t.Fatal("idx_fee_addr must stay inside hot window")
	}
	if !shouldDropFromStatsIndex("idx_fee_addr", "261001", "261031", true) {
		t.Fatal("idx_fee_addr must drop when older than cutoff and summarized")
	}
	if shouldDropFromStatsIndex("idx_fee_addr", "261001", "261031", false) {
		t.Fatal("idx_fee_addr must stay when unsummarized even past cutoff")
	}
}
