package service

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	"github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
)

func newService(t *testing.T, path string) (*Service, *repository.Rules) {
	t.Helper()
	store, err := database.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	repo := repository.NewRules(store)
	svc, err := New(context.Background(), repo)
	if err != nil {
		t.Fatal(err)
	}
	return svc, repo
}

func tempPath(t *testing.T) string { return filepath.Join(t.TempDir(), "engine.db") }

func TestCreateListDelete(t *testing.T) {
	svc, _ := newService(t, tempPath(t))
	ctx := context.Background()
	rule, err := svc.Create(ctx, "u1", []byte(body(`["EUR/USD", "AAPL"]`, cmp)))
	if err != nil {
		t.Fatal(err)
	}
	if len(rule.RuleID) != 16 || rule.UserID != "u1" || rule.Mode != ModeStream {
		t.Fatalf("unexpected rule %+v", rule)
	}
	listed, err := svc.List(ctx, "u1")
	if err != nil || len(listed) != 1 || listed[0].RuleID != rule.RuleID || !reflect.DeepEqual(listed[0].Symbols, rule.Symbols) {
		t.Fatalf("list = %+v, err %v", listed, err)
	}
	if other, _ := svc.List(ctx, "u2"); len(other) != 0 {
		t.Fatalf("users must be isolated: %+v", other)
	}
	if err := svc.Delete(ctx, "u2", rule.RuleID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete by another user: %v", err)
	}
	if err := svc.Delete(ctx, "u1", rule.RuleID); err != nil {
		t.Fatal(err)
	}
	if err := svc.Delete(ctx, "u1", rule.RuleID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second delete: %v", err)
	}
}

func TestUserIDValidation(t *testing.T) {
	svc, _ := newService(t, tempPath(t))
	ctx := context.Background()
	long := strings.Repeat("u", 129)
	want := "user_id: received 129 characters; send 1 to 128 characters"
	for name, err := range map[string]error{
		"create": func() error { _, err := svc.Create(ctx, long, []byte(body(`["A"]`, cmp))); return err }(),
		"list":   func() error { _, err := svc.List(ctx, long); return err }(),
		"delete": svc.Delete(ctx, long, "x"),
	} {
		var invalidErr *InvalidError
		if !errors.As(err, &invalidErr) || invalidErr.Reason != want {
			t.Errorf("%s: %v", name, err)
		}
	}
	var invalidErr *InvalidError
	if _, err := svc.List(ctx, ""); !errors.As(err, &invalidErr) || !strings.HasPrefix(invalidErr.Reason, "user_id: received 0 characters") {
		t.Fatalf("empty user: %v", err)
	}
}

func TestInvalidBodyStoresNothing(t *testing.T) {
	svc, _ := newService(t, tempPath(t))
	if _, err := svc.Create(context.Background(), "u1", []byte(`{}`)); err == nil {
		t.Fatal("want error")
	}
	if got, _ := svc.List(context.Background(), "u1"); len(got) != 0 {
		t.Fatalf("stored %+v", got)
	}
}

func TestIndexTracksCreateAndDelete(t *testing.T) {
	svc, _ := newService(t, tempPath(t))
	ctx := context.Background()
	stream, _ := svc.Create(ctx, "u1", []byte(body(`["EUR/USD", "AAPL"]`, cmp)))
	daily, _ := svc.Create(ctx, "u2", []byte(body(`["AAPL"]`, ind1("1day"))))
	if got := svc.Rules("AAPL"); len(got) != 2 {
		t.Fatalf("AAPL rules = %d", len(got))
	}
	streamSymbols := svc.Symbols(ModeStream)
	sort.Strings(streamSymbols)
	if !reflect.DeepEqual(streamSymbols, []string{"AAPL", "EUR/USD"}) {
		t.Fatalf("stream symbols = %v", streamSymbols)
	}
	if got := svc.Symbols(ModeDaily); !reflect.DeepEqual(got, []string{"AAPL"}) {
		t.Fatalf("daily symbols = %v", got)
	}
	if err := svc.Delete(ctx, "u1", stream.RuleID); err != nil {
		t.Fatal(err)
	}
	if got := svc.Rules("AAPL"); len(got) != 1 || got[0].RuleID != daily.RuleID {
		t.Fatalf("AAPL rules after delete = %+v", got)
	}
	if got := svc.Rules("EUR/USD"); len(got) != 0 {
		t.Fatalf("EUR/USD rules after delete = %+v", got)
	}
}

func TestIndexRebuiltFromStorage(t *testing.T) {
	path := tempPath(t)
	svc, _ := newService(t, path)
	created, err := svc.Create(context.Background(), "u1", []byte(body(`["EUR/USD"]`, cmp)))
	if err != nil {
		t.Fatal(err)
	}
	reopened, _ := newService(t, path)
	got := reopened.Rules("EUR/USD")
	if len(got) != 1 || got[0].RuleID != created.RuleID || got[0].Mode != ModeStream || got[0].Condition.Left == nil {
		t.Fatalf("rebuilt index = %+v", got)
	}
}

func TestOnChangeFiresAfterCreateAndDelete(t *testing.T) {
	svc, _ := newService(t, tempPath(t))
	calls := 0
	svc.OnChange(func() { calls++ })
	rule, _ := svc.Create(context.Background(), "u1", []byte(body(`["A"]`, cmp)))
	_ = svc.Delete(context.Background(), "u1", rule.RuleID)
	if calls != 2 {
		t.Fatalf("hook calls = %d, want 2", calls)
	}
}

func TestCreatedAtHasMillisecondPrecision(t *testing.T) {
	svc, _ := newService(t, tempPath(t))
	svc.now = func() time.Time { return time.Date(2026, 12, 12, 10, 0, 0, 123456789, time.UTC) }
	rule, err := svc.Create(context.Background(), "u1", []byte(body(`["A"]`, cmp)))
	if err != nil {
		t.Fatal(err)
	}
	listed, _ := svc.List(context.Background(), "u1")
	if !listed[0].CreatedAt.Equal(rule.CreatedAt) || rule.CreatedAt.Nanosecond() != 123000000 {
		t.Fatalf("created %v listed %v", rule.CreatedAt, listed[0].CreatedAt)
	}
}

func TestGetIsScopedToUser(t *testing.T) {
	svc, _ := newService(t, tempPath(t))
	rule, err := svc.Create(context.Background(), "u1", []byte(body(`["A"]`, cmp)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := svc.Get("u1", rule.RuleID); err != nil || got.RuleID != rule.RuleID {
		t.Fatalf("owner get: %+v %v", got, err)
	}
	if _, err := svc.Get("u2", rule.RuleID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other user: %v", err)
	}
	if _, err := svc.Get("u1", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing rule: %v", err)
	}
}
