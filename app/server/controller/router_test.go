package controller

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func do(engine *gin.Engine, method, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	return rec
}

func TestHealthz(t *testing.T) {
	rec := do(New(quiet()), http.MethodGet, "/healthz")
	if rec.Code != http.StatusOK || rec.Body.String() != `{"status":"ok"}` {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestNoRouteIsJSON(t *testing.T) {
	rec := do(New(quiet()), http.MethodGet, "/x")
	want := `{"error":"route: no route GET /x; see /openapi.json"}`
	if rec.Code != http.StatusNotFound || rec.Body.String() != want {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestPanicBecomesInternalError(t *testing.T) {
	boom := func(r gin.IRouter) {
		r.GET("/boom", func(*gin.Context) { panic("boom") })
	}
	rec := do(New(quiet(), boom), http.MethodGet, "/boom")
	if rec.Code != http.StatusInternalServerError || rec.Body.String() != `{"error":"internal error"}` {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestOpenAPIDocument(t *testing.T) {
	rec := do(New(quiet()), http.MethodGet, "/openapi.json")
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("%d %s", rec.Code, rec.Header().Get("Content-Type"))
	}
	var doc struct {
		OpenAPI string                    `json:"openapi"`
		Paths   map[string]map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.OpenAPI != "3.1.0" {
		t.Fatalf("openapi = %q", doc.OpenAPI)
	}
	for _, path := range []string{"/users/{user_id}/rules", "/users/{user_id}/rules/{rule_id}", "/users/{user_id}/alerts", "/users/{user_id}/rules/{rule_id}/backtest", "/eval/ticks"} {
		if _, ok := doc.Paths[path]; !ok {
			t.Errorf("missing path %s", path)
		}
	}
}

func TestIndexPage(t *testing.T) {
	rec := do(New(quiet()), http.MethodGet, "/")
	if rec.Code != http.StatusOK {
		t.Fatalf("%d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("content type %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("cache-control %q", cc)
	}
	if !strings.Contains(rec.Body.String(), "<title>Alert Engine</title>") {
		t.Fatal("page title missing")
	}
}

func TestAPIRoutesStillWinOverIndex(t *testing.T) {
	engine := New(quiet())
	for _, path := range []string{"/healthz", "/openapi.json"} {
		if rec := do(engine, http.MethodGet, path); strings.Contains(rec.Body.String(), "<title>") {
			t.Fatalf("%s served the page", path)
		}
	}
	if rec := do(engine, http.MethodGet, "/x"); rec.Code != http.StatusNotFound {
		t.Fatalf("%d", rec.Code)
	}
}
