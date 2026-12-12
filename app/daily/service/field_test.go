package service

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

type fundamentals struct {
	server *httptest.Server
	calls  atomic.Int64
}

func newFundamentals(t *testing.T, types map[string]string, docs map[string]string) *fundamentals {
	f := &fundamentals{}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		endpoint := strings.TrimPrefix(r.URL.Path, "/")
		symbol := r.URL.Query().Get("symbol")
		if endpoint == "time_series" {
			fmt.Fprintf(w, `{"meta":{"type":%q},"values":[{"datetime":"2020-01-01","close":"1"}],"status":"ok"}`, types[symbol])
			return
		}
		body, ok := docs[endpoint+"/"+symbol]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"code":404,"message":"No data were found","status":"error"}`)
			return
		}
		fmt.Fprint(w, body)
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fundamentals) client() *marketdata.Client {
	return marketdata.New(marketdata.Config{BaseURL: f.server.URL, APIKey: testKey, BatchWindow: 5 * time.Millisecond})
}

func fixture(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func fieldOperand(t *testing.T, path string) rules.Operand {
	t.Helper()
	rule := mustRule(t, []string{"A"}, fmt.Sprintf(`{"left":{"field":%q},"op":"gt","right":{"value":0}}`, path))
	return *rule.Condition.Left
}

func TestFieldResolution(t *testing.T) {
	docs := map[string]string{
		"earnings/AAPL":         fixture(t, "AAPL_earnings"),
		"statistics/AAPL":       fixture(t, "AAPL_statistics"),
		"income_statement/AAPL": fixture(t, "AAPL_income_statement"),
		"balance_sheet/AAPL":    fixture(t, "AAPL_balance_sheet"),
		"cash_flow/AAPL":        fixture(t, "AAPL_cash_flow"),
		"statistics/SPY":        fixture(t, "SPY_statistics"),
		"earnings/SPY":          fixture(t, "SPY_earnings"),
		"balance_sheet/SPY":     fixture(t, "SPY_balance_sheet"),
		"custom/AAPL":           `{"meta":{},"custom":{"ratio":"1.5","label":"x","gap":null,"nested":{"a":[10,20]}}}`,
		"flat/AAPL":             `{"meta":{},"ratio":2.5}`,
	}
	types := map[string]string{"AAPL": "Common Stock", "SPY": "ETF", "BTC/USD": "Digital Currency"}
	tests := []struct {
		name   string
		symbol string
		path   string
		want   float64
		ok     bool
	}{
		{"earnings latest", "AAPL", "earnings.earnings.0.surprise_prc", 6.06, true},
		{"earnings previous", "AAPL", "earnings.earnings.1.eps_actual", 2.02, true},
		{"earnings out of range", "AAPL", "earnings.earnings.9.surprise_prc", 0, false},
		{"earnings negative index", "AAPL", "earnings.earnings.-1.surprise_prc", 0, false},
		{"earnings unknown key", "AAPL", "earnings.earnings.0.nope", 0, false},
		{"earnings string leaf", "AAPL", "earnings.earnings.0.time", 0, false},
		{"earnings object leaf", "AAPL", "earnings.earnings.0", 0, false},
		{"earnings array leaf", "AAPL", "earnings.earnings", 0, false},
		{"earnings meta", "AAPL", "earnings.meta.symbol", 0, false},
		{"statistics nested", "AAPL", "statistics.valuations_metrics.trailing_pe", 38.02116, true},
		{"statistics missing", "AAPL", "statistics.valuations_metrics.nope", 0, false},
		{"income statement latest", "AAPL", "income_statement.income_statement.1.sales", 416161000000, true},
		{"income statement float", "AAPL", "income_statement.income_statement.1.eps_diluted", 7.46, true},
		{"income statement null", "AAPL", "income_statement.income_statement.1.minority_interests", 0, false},
		{"income statement nested null", "AAPL", "income_statement.income_statement.1.operating_expense.other_operating_expenses", 0, false},
		{"income statement nested number", "AAPL", "income_statement.income_statement.1.operating_expense.research_and_development", 34550000000, true},
		{"balance sheet nested", "AAPL", "balance_sheet.balance_sheet.0.assets.total_assets", 404548000000, true},
		{"cash flow", "AAPL", "cash_flow.cash_flow.0.end_cash_position", 36305000000, true},
		{"fund statistics resolves", "SPY", "statistics.valuations_metrics.trailing_pe", 21.530834, true},
		{"fund statistics null", "SPY", "statistics.valuations_metrics.forward_pe", 0, false},
		{"fund earnings is missing", "SPY", "earnings.earnings.0.surprise_prc", 0, false},
		{"fund balance sheet is missing", "SPY", "balance_sheet.balance_sheet.0.assets.total_assets", 0, false},
		{"crypto report is missing", "BTC/USD", "earnings.earnings.0.surprise_prc", 0, false},
		{"unknown endpoint", "AAPL", "nosuchendpoint.x", 0, false},
		{"unknown symbol", "ZZZZ", "statistics.valuations_metrics.trailing_pe", 0, false},
		{"numeric string", "AAPL", "custom.ratio", 1.5, true},
		{"non numeric string", "AAPL", "custom.label", 0, false},
		{"null leaf", "AAPL", "custom.gap", 0, false},
		{"array inside object", "AAPL", "custom.nested.a.1", 20, true},
		{"root fallback wins over endpoint key", "AAPL", "flat.ratio", 2.5, true},
	}
	api := newFundamentals(t, types, docs)
	client := api.client()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lookup, err := fieldSource(context.Background(), client, tt.symbol, fieldOperand(t, tt.path))
			if err != nil {
				t.Fatal(err)
			}
			got, ok := lookup("2020-01-01")
			if ok != tt.ok || got != tt.want {
				t.Fatalf("got (%v, %v), want (%v, %v)", got, ok, tt.want, tt.ok)
			}
			if again, okAgain := lookup("2020-02-02"); again != got || okAgain != ok {
				t.Fatal("a field is the same on every date")
			}
		})
	}
}

func TestFieldFetchesAreSharedAndFundsSkipReportCalls(t *testing.T) {
	docs := map[string]string{"earnings/AAPL": fixture(t, "AAPL_earnings"), "earnings/SPY": fixture(t, "SPY_earnings")}
	api := newFundamentals(t, map[string]string{"AAPL": "Common Stock", "SPY": "ETF"}, docs)
	client := api.client()
	ctx := context.Background()
	for _, path := range []string{"earnings.earnings.0.surprise_prc", "earnings.earnings.0.eps_actual", "earnings.earnings.1.eps_actual"} {
		if _, err := fieldSource(ctx, client, "AAPL", fieldOperand(t, path)); err != nil {
			t.Fatal(err)
		}
	}
	if api.calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2 (candles for the type and one earnings document)", api.calls.Load())
	}
	before := api.calls.Load()
	if _, err := fieldSource(ctx, client, "SPY", fieldOperand(t, "earnings.earnings.0.surprise_prc")); err != nil {
		t.Fatal(err)
	}
	if api.calls.Load() != before+1 {
		t.Fatalf("a fund costs only the candles call, got %d extra", api.calls.Load()-before)
	}
}

func TestFieldUpstreamFailureIsAnError(t *testing.T) {
	api := newFundamentals(t, nil, nil)
	api.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	_, err := fieldSource(context.Background(), api.client(), "AAPL", fieldOperand(t, "statistics.valuations_metrics.trailing_pe"))
	if err == nil {
		t.Fatal("a provider outage must not be mistaken for a missing path")
	}
}
