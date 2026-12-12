package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	server "github.com/rebase-master/hackathons-twelvedata/app/server/controller"
)

type alertJSON struct {
	AlertID     string         `json:"alert_id"`
	RuleID      string         `json:"rule_id"`
	Symbol      string         `json:"symbol"`
	TriggeredAt string         `json:"triggered_at"`
	DetectedAt  string         `json:"detected_at"`
	Values      map[string]any `json:"values"`
}

func setup(t *testing.T) (http.Handler, *rules.Service) {
	t.Helper()
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	svc, err := rules.New(context.Background(), rulesrepository.NewRules(store))
	if err != nil {
		t.Fatal(err)
	}
	rule, err := svc.Create(context.Background(), "u1", []byte(`{"symbols":["A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`))
	if err != nil {
		t.Fatal(err)
	}
	repo := repository.NewAlerts(store)
	err = store.WriteTx(context.Background(), func(tx *sql.Tx) error {
		for i := 1; i <= 3; i++ {
			at := time.Date(2026, 12, 12, 15, 0, i, 123000000, time.UTC)
			alert := repository.Alert{RuleID: rule.RuleID, UserID: "u1", Symbol: "A", TriggeredAt: at, DetectedAt: at.Add(time.Second), Vals: `{"price":1.5}`, Firing: i}
			if err := repo.Insert(context.Background(), tx, alert); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return server.New(logger, New(repo).Register), svc
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func listed(t *testing.T, rec *httptest.ResponseRecorder) []alertJSON {
	t.Helper()
	var body struct {
		Alerts []alertJSON `json:"alerts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("status %d body %q: %v", rec.Code, rec.Body, err)
	}
	return body.Alerts
}

func TestListWithoutSinceReturnsEverythingOldestFirst(t *testing.T) {
	h, _ := setup(t)
	alerts := listed(t, get(h, "/users/u1/alerts"))
	if len(alerts) != 3 || alerts[0].TriggeredAt != "2026-12-12T15:00:01.123Z" || alerts[2].DetectedAt != "2026-12-12T15:00:04.123Z" {
		t.Fatalf("alerts = %+v", alerts)
	}
	first := alerts[0]
	if first.AlertID == "" || first.RuleID == "" || first.Symbol != "A" || first.Values["price"] != 1.5 {
		t.Fatalf("first = %+v", first)
	}
}

func TestSinceFiltersOnDetectedAt(t *testing.T) {
	h, _ := setup(t)
	since := url.QueryEscape("2026-12-12T15:00:03.123Z")
	if got := listed(t, get(h, "/users/u1/alerts?since="+since)); len(got) != 2 {
		t.Fatalf("alerts = %+v, want 2", got)
	}
}

func TestOtherUserSeesNothing(t *testing.T) {
	h, _ := setup(t)
	if got := listed(t, get(h, "/users/u2/alerts")); len(got) != 0 {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestBadSinceIsRejectedWithReason(t *testing.T) {
	h, _ := setup(t)
	rec := get(h, "/users/u1/alerts?since=yesterday")
	want := `{"error":"since: received \"yesterday\"; send an RFC 3339 time such as 2026-12-12T15:00:00Z"}`
	if rec.Code != http.StatusBadRequest || rec.Body.String() != want {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
}

func TestPastAlertsSurviveRuleDeletion(t *testing.T) {
	h, svc := setup(t)
	list, err := svc.List(context.Background(), "u1")
	if err != nil || len(list) != 1 {
		t.Fatal(list, err)
	}
	if err := svc.Delete(context.Background(), "u1", list[0].RuleID); err != nil {
		t.Fatal(err)
	}
	if got := listed(t, get(h, "/users/u1/alerts")); len(got) != 3 {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestUserIDIsValidated(t *testing.T) {
	h, _ := setup(t)
	long := make([]byte, 129)
	for i := range long {
		long[i] = 'x'
	}
	if rec := get(h, "/users/"+string(long)+"/alerts"); rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d", rec.Code)
	}
}
