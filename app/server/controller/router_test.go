package controller

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
