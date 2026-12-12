package controller

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	"github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	server "github.com/rebase-master/hackathons-twelvedata/app/server/controller"
)

func newServer(t *testing.T) http.Handler {
	t.Helper()
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	svc, err := rules.New(t.Context(), repository.NewRules(store))
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return server.New(logger, New(svc).Register)
}

func call(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func decode(t *testing.T, rec *httptest.ResponseRecorder, into any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), into); err != nil {
		t.Fatalf("body %q: %v", rec.Body, err)
	}
}

const (
	daily  = `{"name":"ok daily","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}}`
	stream = `{"name":"ok stream","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`
)

func TestCreateValidation(t *testing.T) {
	tests := []struct {
		id     string
		body   string
		status int
		reason string
	}{
		{"V01", `{"name":"bad interval","symbols":["EUR/USD"],"condition":{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}}`, 400, `condition.left.indicator.interval: unsupported interval "13min" (string); allowed: 1min, 5min, 1h (stream), 1day (daily)`},
		{"V02", `{"name":"bad op","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"between","right":{"value":1}}}`, 400, `condition.op: unknown operator "between" (string); allowed: gt, gte, lt, lte, crosses_above, crosses_below`},
		{"V03", `{"name":"bad operand","symbols":["EUR/USD"],"condition":{"left":{"vibes":{}},"op":"gt","right":{"value":1}}}`, 400, `condition.left: unknown operand "vibes"; allowed: value, price, indicator, field`},
		{"V04", `{"name":"no right","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt"}}`, 400, `condition.right: missing; send an operand: {"value": number}, {"price": {}}, {"indicator": {"name", "interval", ...}} or {"field": "endpoint.path"}`},
		{"V05", `{"name":"no symbols","symbols":[],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`, 400, `symbols: missing or empty; send 1 to 100 symbols, e.g. ["EUR/USD"]`},
		{"V06", `{"name": `, 400, `body: invalid JSON: unexpected end of JSON input; send an object {"name": string, "symbols": [string], "condition": object}`},
		{"V07", daily, 201, ""},
		{"V08", stream, 201, ""},
	}
	h := newServer(t)
	for _, tt := range tests {
		t.Run(tt.id, func(t *testing.T) {
			rec := call(h, http.MethodPost, "/users/u1/rules", tt.body)
			if rec.Code != tt.status {
				t.Fatalf("status %d, body %s", rec.Code, rec.Body)
			}
			if tt.status == 201 {
				var out struct {
					RuleID string `json:"rule_id"`
				}
				decode(t, rec, &out)
				if len(out.RuleID) != 16 {
					t.Fatalf("rule_id %q", out.RuleID)
				}
				return
			}
			var out map[string]string
			decode(t, rec, &out)
			if len(out) != 1 || out["error"] != tt.reason {
				t.Fatalf("body %s\nwant error %s", rec.Body, tt.reason)
			}
		})
	}
}

func TestCreateRejectsOversizedBody(t *testing.T) {
	rec := call(newServer(t), http.MethodPost, "/users/u1/rules", strings.Repeat(" ", maxBodyBytes+1))
	if rec.Code != http.StatusBadRequest || rec.Body.String() != `{"error":"body: larger than 1048576 bytes"}` {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestListShapeAndOrder(t *testing.T) {
	h := newServer(t)
	call(h, http.MethodPost, "/users/u1/rules", stream)
	call(h, http.MethodPost, "/users/u1/rules", daily)
	rec := call(h, http.MethodGet, "/users/u1/rules", "")
	var out struct {
		Rules []struct {
			RuleID    string          `json:"rule_id"`
			Name      string          `json:"name"`
			Symbols   []string        `json:"symbols"`
			Condition json.RawMessage `json:"condition"`
			Mode      string          `json:"mode"`
			CreatedAt string          `json:"created_at"`
		} `json:"rules"`
	}
	decode(t, rec, &out)
	if rec.Code != 200 || len(out.Rules) != 2 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	first := out.Rules[0]
	if first.Name != "ok stream" || first.Mode != "stream" || first.Symbols[0] != "EUR/USD" ||
		string(first.Condition) != `{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}` ||
		!strings.HasSuffix(first.CreatedAt, "Z") || first.RuleID == "" {
		t.Fatalf("unexpected rule %+v", first)
	}
	if out.Rules[1].Mode != "daily" {
		t.Fatalf("second rule mode %q", out.Rules[1].Mode)
	}
}

func TestListEmptyIsArray(t *testing.T) {
	rec := call(newServer(t), http.MethodGet, "/users/nobody/rules", "")
	if rec.Code != 200 || rec.Body.String() != `{"rules":[]}` {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestDeleteAndIsolation(t *testing.T) {
	h := newServer(t)
	var created struct {
		RuleID string `json:"rule_id"`
	}
	decode(t, call(h, http.MethodPost, "/users/u1/rules", stream), &created)
	path := "/users/u1/rules/" + created.RuleID

	other := call(h, http.MethodDelete, "/users/u2/rules/"+created.RuleID, "")
	wantReason := `{"error":"rule_id: no rule \"` + created.RuleID + `\" for user \"u2\"; list rules with GET /users/u2/rules"}`
	if other.Code != 404 || other.Body.String() != wantReason {
		t.Fatalf("%d %s", other.Code, other.Body)
	}
	if rec := call(h, http.MethodGet, "/users/u2/rules", ""); rec.Body.String() != `{"rules":[]}` {
		t.Fatalf("u2 sees %s", rec.Body)
	}
	if rec := call(h, http.MethodDelete, path, ""); rec.Code != 204 || rec.Body.Len() != 0 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rec := call(h, http.MethodGet, "/users/u1/rules", ""); rec.Body.String() != `{"rules":[]}` {
		t.Fatalf("deleted rule still listed: %s", rec.Body)
	}
	if rec := call(h, http.MethodDelete, path, ""); rec.Code != 404 {
		t.Fatalf("second delete %d", rec.Code)
	}
}

func TestUserIDTooLong(t *testing.T) {
	rec := call(newServer(t), http.MethodGet, "/users/"+strings.Repeat("u", 129)+"/rules", "")
	want := `{"error":"user_id: received 129 characters; send 1 to 128 characters"}`
	if rec.Code != 400 || rec.Body.String() != want {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}
