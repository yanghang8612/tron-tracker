package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"tron-tracker/database/models"

	"github.com/gin-gonic/gin"
)

func TestTransferFeeQueryValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	s := &Server{}

	cases := []struct {
		name      string
		query     string
		wantCode  int
		wantError string
	}{
		{name: "missing start_date", query: "days=7", wantCode: http.StatusBadRequest, wantError: "invalid start_date format"},
		{name: "bad start_date", query: "start_date=2026-12-14&days=7", wantCode: http.StatusBadRequest, wantError: "invalid start_date format"},
		{name: "missing days", query: "start_date=261214", wantCode: http.StatusBadRequest, wantError: "invalid days parameter"},
		{name: "zero days", query: "start_date=261214&days=0", wantCode: http.StatusBadRequest, wantError: "invalid days parameter"},
		{name: "negative days", query: "start_date=261214&days=-3", wantCode: http.StatusBadRequest, wantError: "invalid days parameter"},
		{name: "non-int days", query: "start_date=261214&days=abc", wantCode: http.StatusBadRequest, wantError: "invalid days parameter"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, "/transfer_fee?"+tc.query, nil)

			s.transferFee(c)

			if w.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body=%s)", w.Code, tc.wantCode, w.Body.String())
			}
			var body map[string]string
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatalf("unmarshal response: %v", err)
			}
			if body["error"] != tc.wantError {
				t.Fatalf("error = %q, want %q", body["error"], tc.wantError)
			}
		})
	}
}

func TestTransferFeeStatisticJSONContract(t *testing.T) {
	rec := models.TransferFeeStatistic{
		ID:                 99,
		TronLowPrice:       1.8,
		TronHighPrice:      3.6,
		EthLowPrice:        0.01,
		EthHighPrice:       0.02,
		BscLowPrice:        0.001,
		BscHighPrice:       0.002,
		PolygonLowPrice:    0.0005,
		PolygonHighPrice:   0.0008,
		AvalancheLowPrice:  0.003,
		AvalancheHighPrice: 0.004,
		SolanaLowPrice:     0.01,
		SolanaHighPrice:    0.023,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]float64
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal as float64 map (compatible with legacy net.GetFees): %v (raw=%s)", err, string(raw))
	}
	wantKeys := []string{
		"tronLowPrice", "tronHighPrice",
		"ethLowPrice", "ethHighPrice",
		"bscLowPrice", "bscHighPrice",
		"polygonLowPrice", "polygonHighPrice",
		"avalancheLowPrice", "avalancheHighPrice",
		"solanaLowPrice", "solanaHighPrice",
	}
	if len(m) != len(wantKeys) {
		t.Fatalf("json key count = %d, want %d (%v)", len(m), len(wantKeys), m)
	}
	for _, k := range wantKeys {
		if _, ok := m[k]; !ok {
			t.Errorf("missing expected json key %q", k)
		}
	}
}
