package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	alertscontroller "github.com/rebase-master/hackathons-twelvedata/app/alerts/controller"
	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulescontroller "github.com/rebase-master/hackathons-twelvedata/app/rules/controller"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	server "github.com/rebase-master/hackathons-twelvedata/app/server/controller"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
)

const token = "secret-token"

func newServer(t *testing.T, configured string) http.Handler {
	t.Helper()
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ruleService, err := rules.New(context.Background(), rulesrepository.NewRules(store))
	if err != nil {
		t.Fatal(err)
	}
	alertsRepo := alertsrepository.NewAlerts(store)
	ingest, err := stream.New(context.Background(), store, ruleService, alerts.New(alertsRepo), repository.NewState(store))
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return server.New(logger,
		rulescontroller.New(ruleService).Register,
		alertscontroller.New(alertsRepo).Register,
		New(ingest, configured).Register)
}

func do(h http.Handler, method, path, auth, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func post(h http.Handler, body string) *httptest.ResponseRecorder {
	return do(h, http.MethodPost, "/eval/ticks", "Bearer "+token, body)
}

func errorOf(rec *httptest.ResponseRecorder) string {
	var body struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return body.Error
}

func TestTokenIsRequired(t *testing.T) {
	const want = "authorization: missing or invalid bearer token; send Authorization: Bearer <token>"
	body := `{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`
	h := newServer(t, token)
	for name, auth := range map[string]string{"none": "", "wrong": "Bearer nope", "scheme": "Basic " + token, "bare": token} {
		if rec := do(h, http.MethodPost, "/eval/ticks", auth, body); rec.Code != http.StatusUnauthorized || errorOf(rec) != want {
			t.Fatalf("%s: status %d body %s", name, rec.Code, rec.Body)
		}
	}
	unconfigured := newServer(t, "")
	if rec := do(unconfigured, http.MethodPost, "/eval/ticks", "Bearer ", body); rec.Code != http.StatusUnauthorized {
		t.Fatalf("empty token: status %d", rec.Code)
	}
}

func TestEveryTickFieldIsValidated(t *testing.T) {
	const hint = `send {"ticks": [{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}]}`
	ok := `{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}`
	tests := []struct{ name, body, reason string }{
		{"broken json", `{"ticks": [`, `body: invalid JSON: unexpected end of JSON input; ` + hint},
		{"not an object", `[1]`, `body: received array; ` + hint},
		{"missing ticks", `{}`, `ticks: missing; ` + hint},
		{"ticks not array", `{"ticks": 3}`, `ticks: received number; ` + hint},
		{"empty ticks", `{"ticks": []}`, `ticks: empty; ` + hint},
		{"tick not object", `{"ticks": [` + ok + `, 5]}`, `ticks[1]: received number; send an object {"symbol", "price", "timestamp"}`},
		{"missing symbol", `{"ticks": [{"price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].symbol: missing; /eval/ticks accepts only symbols starting with "EVAL:"`},
		{"market symbol", `{"ticks": [{"symbol":"BTC/USD","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].symbol: received "BTC/USD"; /eval/ticks accepts only symbols starting with "EVAL:"`},
		{"missing price", `{"ticks": [{"symbol":"EVAL:A","timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].price: missing; send a positive number, e.g. 1.0849`},
		{"string price", `{"ticks": [{"symbol":"EVAL:A","price":"1.5","timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].price: received "1.5"; send a positive number, e.g. 1.0849`},
		{"zero price", `{"ticks": [{"symbol":"EVAL:A","price":0,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].price: received 0; send a positive number, e.g. 1.0849`},
		{"negative price", `{"ticks": [{"symbol":"EVAL:A","price":-2,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0].price: received -2; send a positive number, e.g. 1.0849`},
		{"missing timestamp", `{"ticks": [{"symbol":"EVAL:A","price":1}]}`, `ticks[0].timestamp: missing; send an RFC 3339 time such as 2026-12-12T15:00:00.120Z`},
		{"bad timestamp", `{"ticks": [{"symbol":"EVAL:A","price":1,"timestamp":"noon"}]}`, `ticks[0].timestamp: received "noon"; send an RFC 3339 time such as 2026-12-12T15:00:00.120Z`},
	}
	h := newServer(t, token)
	for _, tc := range tests {
		rec := post(h, tc.body)
		if rec.Code != http.StatusBadRequest || errorOf(rec) != tc.reason {
			t.Errorf("%s: status %d reason %q, want %q", tc.name, rec.Code, errorOf(rec), tc.reason)
		}
	}
}

func TestAcceptedBatchIsReadableImmediately(t *testing.T) {
	h := newServer(t, token)
	rule := do(h, http.MethodPost, "/users/u1/rules", "", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`)
	if rule.Code != http.StatusCreated {
		t.Fatalf("rule: %d %s", rule.Code, rule.Body)
	}
	rec := post(h, `{"ticks":[
		{"symbol":"EVAL:A","price":1.0849,"timestamp":"2026-12-12T15:00:00.120Z"},
		{"symbol":"EVAL:A","price":1.0852,"timestamp":"2026-12-12T15:00:00.480Z"}]}`)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"accepted":2}` {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
	list := do(h, http.MethodGet, "/users/u1/alerts", "", "")
	var body struct {
		Alerts []struct {
			Symbol      string             `json:"symbol"`
			TriggeredAt string             `json:"triggered_at"`
			Values      map[string]float64 `json:"values"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal(list.Body.Bytes(), &body); err != nil || len(body.Alerts) != 1 {
		t.Fatalf("alerts %s: %v", list.Body, err)
	}
	if got := body.Alerts[0]; got.Symbol != "EVAL:A" || got.TriggeredAt != "2026-12-12T15:00:00.480Z" || got.Values["price"] != 1.0852 {
		t.Fatalf("alert = %+v", got)
	}
}

func TestRejectedBatchAppliesNothing(t *testing.T) {
	h := newServer(t, token)
	do(h, http.MethodPost, "/users/u1/rules", "", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	rec := post(h, `{"ticks":[
		{"symbol":"EVAL:A","price":5,"timestamp":"2026-12-12T15:00:00.480Z"},
		{"symbol":"EVAL:A","price":5,"timestamp":"2026-12-12T15:00:00.100Z"}]}`)
	want := "ticks[1]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick at 2026-12-12T15:00:00.480Z; send ticks of one symbol in timestamp order"
	if rec.Code != http.StatusBadRequest || errorOf(rec) != want {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
	if list := do(h, http.MethodGet, "/users/u1/alerts", "", ""); list.Body.String() != `{"alerts":[]}` {
		t.Fatalf("alerts %s", list.Body)
	}
}

func TestOversizedBodyIsRejected(t *testing.T) {
	h := newServer(t, token)
	rec := post(h, `{"ticks":[`+strings.Repeat(" ", maxBodyBytes)+`]}`)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "body: larger than") {
		t.Fatalf("status %d body %.80s", rec.Code, rec.Body)
	}
}
