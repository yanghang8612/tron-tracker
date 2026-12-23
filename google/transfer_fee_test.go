package google

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"tron-tracker/config"
	"tron-tracker/net"

	"go.uber.org/zap"
)

func TestGetTransferFeesFallsBackToFeeNodeWhenDBNil(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/transfer_fee" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if r.URL.Query().Get("start_date") != "261214" || r.URL.Query().Get("days") != "7" {
			t.Fatalf("unexpected query: %s", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"tronLowPrice":1.8,"tronHighPrice":3.6,"ethLowPrice":0.01,"ethHighPrice":0.02}`)
	}))
	defer srv.Close()

	net.Init(&config.NetConfig{FeeNode: srv.URL})
	defer net.Init(&config.NetConfig{})

	u := &Updater{logger: zap.NewNop().Sugar()}
	got := u.getTransferFees(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC), 7)
	if got.TronLowPrice != 1.8 || got.TronHighPrice != 3.6 || got.EthLowPrice != 0.01 || got.EthHighPrice != 0.02 {
		t.Fatalf("unexpected fallback fees: %+v", got)
	}

	// Empty FeeNode returns zero struct without panicking.
	net.Init(&config.NetConfig{})
	empty := u.getTransferFees(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), 7)
	if empty.HasData() {
		t.Fatalf("expected empty fees when both DB and FeeNode unavailable, got %+v", empty)
	}
}
