package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"tron-tracker/database/models"
)

func TestCollectEnergyProviderAggregator(t *testing.T) {
	store := newTestStore()
	binCharger := addrN(1)
	okxCharger1 := addrN(2)
	okxCharger2 := addrN(3)
	fakeCharger := addrN(4)
	nonCharger := addrN(5)

	store.applyModel(&models.Charger{ID: 1, Address: binCharger, ExchangeName: "Binance", IsFake: false})
	store.applyModel(&models.Charger{ID: 2, Address: okxCharger1, ExchangeName: "OKX", IsFake: false})
	store.applyModel(&models.Charger{ID: 3, Address: okxCharger2, ExchangeName: "OKX", IsFake: false})
	store.applyModel(&models.Charger{ID: 4, Address: fakeCharger, ExchangeName: "OKX", IsFake: true})

	agg := newCollectEnergyProviderAggregator(store.Lookup)

	// Empty returns non-nil empty slice.
	if empty := agg.results(); empty == nil || len(empty) != 0 {
		t.Fatalf("empty results = %#v, want non-nil empty slice", empty)
	}

	// Excluded destinations: non-charger and fake charger.
	agg.add("providerA", nonCharger, "999999")
	agg.add("providerA", fakeCharger, "999999")

	// Valid chargers, including clamping and >uint64 big.Int accumulation.
	agg.add("providerB", okxCharger1, "200")
	agg.add("providerA", okxCharger1, "1000")
	agg.add("providerA", okxCharger2, "184467440737095516160") // > uint64 max
	agg.add("providerA", okxCharger1, "")                      // clamped to 0, still counts tx
	agg.add("providerA", okxCharger1, "<nil>")                 // clamped to 0, still counts tx
	agg.add("providerA", okxCharger1, strings.Repeat("9", 66)) // > 65 digits clamped to 0

	// Tie-breaker on equal amount (0): provider ASC.
	agg.add("providerZ", binCharger, "")
	agg.add("providerM", binCharger, "<nil>")

	got := agg.results()
	want := []CollectEnergyProvider{
		{Exchange: "Binance", Provider: "providerM", TxCount: 1, DelegatedAmount: "0"},
		{Exchange: "Binance", Provider: "providerZ", TxCount: 1, DelegatedAmount: "0"},
		{Exchange: "OKX", Provider: "providerA", TxCount: 5, DelegatedAmount: "184467440737095517160"},
		{Exchange: "OKX", Provider: "providerB", TxCount: 1, DelegatedAmount: "200"},
	}

	if len(got) != len(want) {
		t.Fatalf("len(got)=%d want=%d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestWithCancelableConnPreCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	called := false
	err := withCancelableConn(ctx, nil, func(*sql.Conn) error {
		called = true
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v, want context.Canceled", err)
	}
	if called {
		t.Fatal("callback must not be invoked when ctx is already canceled")
	}
}
