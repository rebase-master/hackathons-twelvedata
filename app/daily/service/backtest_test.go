package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

const testKey = "test-key"

var testNow = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

type fixtureRow struct {
	Date  string
	Close float64
	RSI   float64
	SMA   float64
	Extra map[string]float64
}

type fakeAPI struct {
	server *httptest.Server
	calls  atomic.Int64
	data   map[string][]fixtureRow
}

func newFakeAPI(t *testing.T, data map[string][]fixtureRow) *fakeAPI {
	api := &fakeAPI{data: data}
	api.server = httptest.NewServer(http.HandlerFunc(api.serve))
	t.Cleanup(api.server.Close)
	return api
}

func (a *fakeAPI) serve(w http.ResponseWriter, r *http.Request) {
	a.calls.Add(1)
	endpoint := strings.TrimPrefix(r.URL.Path, "/")
	symbols := strings.Split(r.URL.Query().Get("symbol"), ",")
	if endpoint != "time_series" && endpoint != "rsi" && endpoint != "sma" && endpoint != "macd" {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, "404 page not found")
		return
	}
	parts := make([]string, len(symbols))
	for i, symbol := range symbols {
		parts[i] = fmt.Sprintf("%q:%s", symbol, a.body(endpoint, symbol))
	}
	if len(symbols) == 1 {
		fmt.Fprint(w, a.body(endpoint, symbols[0]))
		return
	}
	fmt.Fprintf(w, "{%s}", strings.Join(parts, ","))
}

func (a *fakeAPI) body(endpoint, symbol string) string {
	rows, ok := a.data[symbol]
	if !ok {
		return `{"code":404,"message":"symbol not found","status":"error"}`
	}
	values := make([]string, 0, len(rows))
	for i := len(rows) - 1; i >= 0; i-- {
		r := rows[i]
		var fields string
		switch endpoint {
		case "time_series":
			fields = fmt.Sprintf(`"open":"1","close":"%v"`, r.Close)
		case "rsi":
			fields = fmt.Sprintf(`"rsi":"%v"`, r.RSI)
		case "sma":
			fields = fmt.Sprintf(`"sma":"%v"`, r.SMA)
		case "macd":
			fields = fmt.Sprintf(`"macd":"%v","macd_signal":"%v","macd_hist":"%v"`, r.Extra["macd"], r.Extra["macd_signal"], r.Extra["macd_hist"])
		}
		values = append(values, fmt.Sprintf(`{"datetime":%q,%s}`, r.Date, fields))
	}
	return fmt.Sprintf(`{"meta":{"symbol":%q,"type":"Common Stock"},"values":[%s],"status":"ok"}`, symbol, strings.Join(values, ","))
}

func newService(t *testing.T, data map[string][]fixtureRow) (*Service, *fakeAPI) {
	t.Helper()
	api := newFakeAPI(t, data)
	limiter := marketdata.NewLimiter(610, func() time.Time { return testNow })
	client := marketdata.New(marketdata.Config{
		BaseURL: api.server.URL, APIKey: testKey, Limiter: limiter,
		Now: func() time.Time { return testNow }, BatchWindow: 5 * time.Millisecond,
	})
	svc := New(client)
	svc.now = func() time.Time { return testNow }
	return svc, api
}

func mustRule(t *testing.T, symbols []string, condition string) rules.Rule {
	t.Helper()
	list, _ := json.Marshal(symbols)
	rule, err := rules.ParseRule([]byte(fmt.Sprintf(`{"name":"t","symbols":%s,"condition":%s}`, list, condition)))
	if err != nil {
		t.Fatal(err)
	}
	return rule
}

func hits(alerts []BacktestAlert) []string {
	out := make([]string, len(alerts))
	for i, a := range alerts {
		out[i] = a.Symbol + "@" + a.TriggeredAt
	}
	sort.Strings(out)
	return out
}

func same(a, b []string) bool {
	return strings.Join(a, ",") == strings.Join(b, ",")
}

func publicFixtures(t *testing.T) map[string][]fixtureRow {
	t.Helper()
	raw, err := os.ReadFile("../../../evals/public_candles.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Candles map[string][]struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
			RSI   float64 `json:"rsi_14"`
			SMA   float64 `json:"sma_20"`
		} `json:"candles"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	data := map[string][]fixtureRow{}
	for symbol, rows := range file.Candles {
		for _, r := range rows {
			data[symbol] = append(data[symbol], fixtureRow{Date: r.Date, Close: r.Close, RSI: r.RSI, SMA: r.SMA})
		}
	}
	return data
}

func TestPublicDailyCases(t *testing.T) {
	raw, err := os.ReadFile("../../../evals/public_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases struct {
		Daily []struct {
			ID       string          `json:"id"`
			Rule     json.RawMessage `json:"rule"`
			Days     int             `json:"days"`
			Expected []struct {
				Symbol string `json:"symbol"`
				Date   string `json:"date"`
			} `json:"expected"`
		} `json:"daily"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	svc, _ := newService(t, publicFixtures(t))
	for _, c := range cases.Daily {
		t.Run(c.ID, func(t *testing.T) {
			rule, err := rules.ParseRule(c.Rule)
			if err != nil {
				t.Fatal(err)
			}
			alerts, err := svc.Backtest(context.Background(), rule, c.Days)
			if err != nil {
				t.Fatal(err)
			}
			want := make([]string, len(c.Expected))
			for i, e := range c.Expected {
				want[i] = e.Symbol + "@" + e.Date
			}
			sort.Strings(want)
			if got := hits(alerts); !same(got, want) {
				t.Fatalf("got  %v\nwant %v", got, want)
			}
		})
	}
}

func series(symbol string, closes ...float64) map[string][]fixtureRow {
	rows := make([]fixtureRow, len(closes))
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i, c := range closes {
		rows[i] = fixtureRow{Date: start.AddDate(0, 0, i).Format("2006-01-02"), Close: c, RSI: c * 10, SMA: 5}
	}
	return map[string][]fixtureRow{symbol: rows}
}

func TestBacktestOperators(t *testing.T) {
	closes := []float64{1, 2, 3, 2, 1, 2, 3}
	tests := []struct {
		op   string
		want []string
	}{
		{"gt", []string{"A@2026-12-03", "A@2026-12-07"}},
		{"gte", []string{"A@2026-12-02", "A@2026-12-06"}},
		{"lt", []string{"A@2026-12-01", "A@2026-12-04"}},
		{"lte", []string{"A@2026-12-01", "A@2026-12-04"}},
		{"crosses_above", []string{"A@2026-12-03", "A@2026-12-07"}},
		{"crosses_below", []string{"A@2026-12-04"}},
	}
	svc, _ := newService(t, series("A", closes...))
	for _, tt := range tests {
		t.Run(tt.op, func(t *testing.T) {
			rule := mustRule(t, []string{"A"}, fmt.Sprintf(`{"left":{"price":{}},"op":%q,"right":{"value":2.5}}`, tt.op))
			if tt.op == "gte" || tt.op == "lte" {
				rule = mustRule(t, []string{"A"}, fmt.Sprintf(`{"left":{"price":{}},"op":%q,"right":{"value":2}}`, tt.op))
			}
			alerts, err := svc.Backtest(context.Background(), rule, 30)
			if err != nil {
				t.Fatal(err)
			}
			if got := hits(alerts); !same(got, tt.want) {
				t.Fatalf("got %v want %v", got, tt.want)
			}
		})
	}
}

func TestBacktestValuesHoldOperands(t *testing.T) {
	svc, _ := newService(t, series("A", 1, 3))
	rule := mustRule(t, []string{"A"}, `{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`)
	alerts, err := svc.Backtest(context.Background(), rule, 30)
	if err != nil || len(alerts) != 0 {
		t.Fatalf("%v %v", alerts, err)
	}
	rule = mustRule(t, []string{"A"}, `{"left":{"price":{}},"op":"lt","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`)
	alerts, _ = svc.Backtest(context.Background(), rule, 30)
	if len(alerts) != 1 || alerts[0].Values["price"] != 1 || alerts[0].Values["indicator:sma/1day?time_period=20"] != 5 {
		t.Fatalf("alerts = %+v", alerts)
	}
}

func TestBacktestNestedThreeDeep(t *testing.T) {
	svc, _ := newService(t, series("A", 1, 5, 9, 5, 12, 2))
	rule := mustRule(t, []string{"A"}, `{"all":[
		{"any":[
			{"all":[
				{"any":[
					{"left":{"price":{}},"op":"gt","right":{"value":8}},
					{"left":{"price":{}},"op":"lt","right":{"value":2}}]},
				{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"gt","right":{"value":0}}]},
			{"left":{"price":{}},"op":"gt","right":{"value":100}}]},
		{"left":{"price":{}},"op":"gte","right":{"value":1}}]}`)
	alerts, err := svc.Backtest(context.Background(), rule, 30)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"A@2026-12-01", "A@2026-12-03", "A@2026-12-05"}
	if got := hits(alerts); !same(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestBacktestIndicatorAgainstIndicator(t *testing.T) {
	data := series("A", 1, 1, 1, 1)
	for i, rsi := range []float64{40, 60, 40, 60} {
		data["A"][i].RSI = rsi
		data["A"][i].SMA = 50
	}
	svc, _ := newService(t, data)
	rule := mustRule(t, []string{"A"}, `{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`)
	alerts, err := svc.Backtest(context.Background(), rule, 30)
	if err != nil {
		t.Fatal(err)
	}
	if got := hits(alerts); !same(got, []string{"A@2026-12-02", "A@2026-12-04"}) {
		t.Fatalf("got %v", got)
	}
}

func TestBacktestMultipleOutputIndicator(t *testing.T) {
	data := series("A", 1, 1, 1)
	for i, hist := range []float64{-1, 1, -2} {
		data["A"][i].Extra = map[string]float64{"macd": 7, "macd_signal": 8, "macd_hist": hist}
	}
	svc, _ := newService(t, data)
	hist := mustRule(t, []string{"A"}, `{"left":{"indicator":{"name":"macd","interval":"1day","output":"macd_hist"}},"op":"gt","right":{"value":0}}`)
	alerts, err := svc.Backtest(context.Background(), hist, 30)
	if err != nil || !same(hits(alerts), []string{"A@2026-12-02"}) {
		t.Fatalf("%v %v", hits(alerts), err)
	}
	byDefault := mustRule(t, []string{"A"}, `{"left":{"indicator":{"name":"macd","interval":"1day"}},"op":"gt","right":{"value":6}}`)
	alerts, err = svc.Backtest(context.Background(), byDefault, 30)
	if err != nil || !same(hits(alerts), []string{"A@2026-12-01"}) {
		t.Fatalf("default output must be macd: %v %v", hits(alerts), err)
	}
}

func TestBacktestKeepsStatePerSymbol(t *testing.T) {
	data := series("A", 1, 3, 3, 1, 3)
	for symbol, closes := range series("B", 3, 3, 1, 3, 3) {
		data[symbol] = closes
	}
	svc, _ := newService(t, data)
	rule := mustRule(t, []string{"A", "B"}, `{"left":{"price":{}},"op":"crosses_above","right":{"value":2}}`)
	alerts, err := svc.Backtest(context.Background(), rule, 30)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"A@2026-12-02", "A@2026-12-05", "B@2026-12-04"}
	if got := hits(alerts); !same(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestBacktestWindowAndPriming(t *testing.T) {
	svc, _ := newService(t, series("A", 1, 3, 3, 3, 1, 3, 3))
	rule := mustRule(t, []string{"A"}, `{"left":{"price":{}},"op":"gt","right":{"value":2}}`)
	alerts, _ := svc.Backtest(context.Background(), rule, 5)
	if got := hits(alerts); !same(got, []string{"A@2026-12-06"}) {
		t.Fatalf("days=5 must not fire on day 1 when the rule was already true the day before: %v", got)
	}
	alerts, _ = svc.Backtest(context.Background(), rule, 2)
	if got := hits(alerts); !same(got, []string{"A@2026-12-06"}) {
		t.Fatalf("days=2: %v", got)
	}
	alerts, _ = svc.Backtest(context.Background(), rule, 1)
	if len(alerts) != 0 {
		t.Fatalf("days=1 starts inside a true period: %v", hits(alerts))
	}
	cross := mustRule(t, []string{"A"}, `{"left":{"price":{}},"op":"crosses_above","right":{"value":2}}`)
	alerts, _ = svc.Backtest(context.Background(), cross, 3)
	if got := hits(alerts); !same(got, []string{"A@2026-12-06"}) {
		t.Fatalf("crossing needs the day before the window: %v", got)
	}
}

func TestBacktestDropsTodaysOpenCandle(t *testing.T) {
	data := series("A", 1, 1)
	data["A"] = append(data["A"], fixtureRow{Date: "2026-12-12", Close: 99}, fixtureRow{Date: "2026-12-13", Close: 99})
	svc, _ := newService(t, data)
	rule := mustRule(t, []string{"A"}, `{"left":{"price":{}},"op":"gt","right":{"value":50}}`)
	alerts, err := svc.Backtest(context.Background(), rule, 30)
	if err != nil || len(alerts) != 0 {
		t.Fatalf("open candle must be ignored: %v %v", alerts, err)
	}
}

func TestBacktestUnknownSymbolAndIndicatorAreEmpty(t *testing.T) {
	svc, _ := newService(t, series("A", 1, 2))
	for name, condition := range map[string]string{
		"unknown symbol":    `{"left":{"price":{}},"op":"gt","right":{"value":0}}`,
		"unknown indicator": `{"left":{"indicator":{"name":"nosuchind","interval":"1day"}},"op":"gt","right":{"value":0}}`,
		"field operand":     `{"left":{"field":"statistics.x"},"op":"gt","right":{"value":0}}`,
	} {
		symbol := "A"
		if name == "unknown symbol" {
			symbol = "NOPE"
		}
		alerts, err := svc.Backtest(context.Background(), mustRule(t, []string{symbol}, condition), 30)
		if err != nil || len(alerts) != 0 {
			t.Errorf("%s: %v %v", name, alerts, err)
		}
	}
}

func TestBacktestEvalSymbolsMakeNoCalls(t *testing.T) {
	svc, api := newService(t, series("A", 1, 2))
	rule := mustRule(t, []string{"EVAL:A"}, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	alerts, err := svc.Backtest(context.Background(), rule, 30)
	if err != nil || len(alerts) != 0 || api.calls.Load() != 0 {
		t.Fatalf("%v %v calls %d", alerts, err, api.calls.Load())
	}
}

func TestBacktestRejectsStreamIndicators(t *testing.T) {
	svc, _ := newService(t, series("A", 1, 2))
	rule := mustRule(t, []string{"A"}, `{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"gt","right":{"value":0}}`)
	_, err := svc.Backtest(context.Background(), rule, 30)
	var invalid *rules.InvalidError
	if !errors.As(err, &invalid) || !strings.Contains(invalid.Reason, "stream interval") {
		t.Fatalf("err = %v", err)
	}
}

func TestBacktestSharesCallsAcrossSymbols(t *testing.T) {
	data := series("A", 1, 2)
	for _, s := range []string{"B", "C", "D"} {
		data[s] = data["A"]
	}
	svc, api := newService(t, data)
	rule := mustRule(t, []string{"A", "B", "C", "D"}, `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`)
	if _, err := svc.Backtest(context.Background(), rule, 30); err != nil {
		t.Fatal(err)
	}
	if api.calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2 (one batched time_series, one batched sma)", api.calls.Load())
	}
}

func TestBacktestReportsUpstreamFailure(t *testing.T) {
	svc, api := newService(t, series("A", 1, 2))
	api.server.Close()
	rule := mustRule(t, []string{"A"}, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	_, err := svc.Backtest(context.Background(), rule, 30)
	var upstream *UpstreamError
	if !errors.As(err, &upstream) || strings.Contains(err.Error(), testKey) {
		t.Fatalf("err = %v", err)
	}
}
