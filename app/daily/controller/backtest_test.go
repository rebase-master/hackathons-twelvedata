package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	daily "github.com/rebase-master/hackathons-twelvedata/app/daily/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rulescontroller "github.com/rebase-master/hackathons-twelvedata/app/rules/controller"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	server "github.com/rebase-master/hackathons-twelvedata/app/server/controller"
)

func candle(date, close string) string {
	return fmt.Sprintf(`{"datetime":%q,"open":"1","close":%q}`, date, close)
}

func newServer(t *testing.T, upstream http.HandlerFunc) (http.Handler, *rules.Service) {
	t.Helper()
	api := httptest.NewServer(upstream)
	t.Cleanup(api.Close)
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ruleService, err := rules.New(context.Background(), rulesrepository.NewRules(store))
	if err != nil {
		t.Fatal(err)
	}
	client := marketdata.New(marketdata.Config{BaseURL: api.URL, APIKey: "k", BatchWindow: 5e6})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := server.New(logger, rulescontroller.New(ruleService).Register, New(ruleService, daily.New(client)).Register)
	return handler, ruleService
}

func okUpstream(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintf(w, `{"meta":{"type":"Common Stock"},"values":[%s,%s,%s],"status":"ok"}`,
		candle("2020-01-03", "1"), candle("2020-01-02", "3"), candle("2020-01-01", "1"))
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func createRule(t *testing.T, svc *rules.Service, user string) string {
	t.Helper()
	rule, err := svc.Create(context.Background(), user, []byte(`{"symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":2}}}`))
	if err != nil {
		t.Fatal(err)
	}
	return rule.RuleID
}

func TestBacktestResponseShape(t *testing.T) {
	h, svc := newServer(t, okUpstream)
	id := createRule(t, svc, "u1")
	rec := get(h, "/users/u1/rules/"+id+"/backtest?days=30")
	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	var out struct {
		Alerts []struct {
			Symbol      string             `json:"symbol"`
			TriggeredAt string             `json:"triggered_at"`
			Values      map[string]float64 `json:"values"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Alerts) != 1 || out.Alerts[0].Symbol != "AAPL" || out.Alerts[0].TriggeredAt != "2020-01-02" || out.Alerts[0].Values["price"] != 3 {
		t.Fatalf("alerts = %+v", out.Alerts)
	}
}

func TestBacktestDefaultsToThirtyDaysAndEmptyIsArray(t *testing.T) {
	h, svc := newServer(t, okUpstream)
	rule, _ := svc.Create(context.Background(), "u1", []byte(`{"symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":100}}}`))
	rec := get(h, "/users/u1/rules/"+rule.RuleID+"/backtest")
	if rec.Code != 200 || rec.Body.String() != `{"alerts":[]}` {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestBacktestRejectsBadDays(t *testing.T) {
	h, svc := newServer(t, okUpstream)
	id := createRule(t, svc, "u1")
	for _, days := range []string{"abc", "0", "-3", "366", "", "2.5"} {
		rec := get(h, "/users/u1/rules/"+id+"/backtest?days="+days)
		want := fmt.Sprintf(`{"error":"days: received \"%s\"; send an integer from 1 to 365"}`, days)
		if rec.Code != 400 || rec.Body.String() != want {
			t.Errorf("days=%q: %d %s", days, rec.Code, rec.Body)
		}
	}
	if rec := get(h, "/users/u1/rules/"+id+"/backtest?days=365"); rec.Code != 200 {
		t.Fatalf("days=365: %d", rec.Code)
	}
}

func TestBacktestUnknownAndForeignRulesAre404(t *testing.T) {
	h, svc := newServer(t, okUpstream)
	id := createRule(t, svc, "u1")
	for _, path := range []string{"/users/u2/rules/" + id + "/backtest", "/users/u1/rules/missing/backtest"} {
		if rec := get(h, path); rec.Code != 404 || !strings.HasPrefix(rec.Body.String(), `{"error":"rule_id: no rule `) {
			t.Errorf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}
}

func TestBacktestStreamIndicatorIs400(t *testing.T) {
	h, svc := newServer(t, okUpstream)
	rule, err := svc.Create(context.Background(), "u1", []byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"gt","right":{"value":1}}}`))
	if err != nil {
		t.Fatal(err)
	}
	rec := get(h, "/users/u1/rules/"+rule.RuleID+"/backtest")
	want := `{"error":"condition.left: indicator rsi 5min is a stream interval; backtest evaluates daily candles only, so use interval 1day"}`
	if rec.Code != 400 || rec.Body.String() != want {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestBacktestUpstreamFailureIs502(t *testing.T) {
	h, svc := newServer(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	id := createRule(t, svc, "u1")
	rec := get(h, "/users/u1/rules/"+id+"/backtest")
	if rec.Code != http.StatusBadGateway || !strings.HasPrefix(rec.Body.String(), `{"error":"upstream: `) || strings.Contains(rec.Body.String(), "apikey") {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestBacktestInvalidUserID(t *testing.T) {
	h, _ := newServer(t, okUpstream)
	rec := get(h, "/users/"+strings.Repeat("u", 129)+"/rules/x/backtest")
	if rec.Code != 400 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}
