package controller

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/server/response"
	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
)

const (
	maxBodyBytes = 8 << 20
	evalPrefix   = "EVAL:"
	bearerPrefix = "Bearer "

	bodyHint      = `send {"ticks": [{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}]}`
	tickHint      = `send an object {"symbol", "price", "timestamp"}`
	symbolHint    = `/eval/ticks accepts only symbols starting with "EVAL:"`
	priceHint     = `send a positive number, e.g. 1.0849`
	timestampHint = `send an RFC 3339 time such as 2026-12-12T15:00:00.120Z`
)

type Controller struct {
	ingest *stream.Service
	token  [sha256.Size]byte
	secret bool
}

func New(ingest *stream.Service, token string) *Controller {
	return &Controller{ingest: ingest, token: sha256.Sum256([]byte(token)), secret: token != ""}
}

func (h *Controller) Register(r gin.IRouter) {
	r.Group("/eval", h.authorize).POST("/ticks", h.ticks)
}

func (h *Controller) authorize(c *gin.Context) {
	given, found := strings.CutPrefix(c.GetHeader("Authorization"), bearerPrefix)
	sum := sha256.Sum256([]byte(given))
	if !found || !h.secret || subtle.ConstantTimeCompare(sum[:], h.token[:]) != 1 {
		response.Error(c, http.StatusUnauthorized,
			"authorization: missing or invalid bearer token; send Authorization: Bearer <token>")
	}
}

func (h *Controller) ticks(c *gin.Context) {
	body, ok := response.ReadBody(c, maxBodyBytes)
	if !ok {
		return
	}
	ticks, err := parseTicks(body)
	if err != nil {
		response.Fail(c, err)
		return
	}
	accepted, err := h.ingest.Ingest(c.Request.Context(), ticks)
	if err != nil {
		response.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"accepted": accepted})
}

func parseTicks(body []byte) ([]stream.Tick, error) {
	var top any
	if err := json.Unmarshal(body, &top); err != nil {
		return nil, reject("body: invalid JSON: %v; %s", err, bodyHint)
	}
	fields, ok := top.(map[string]any)
	if !ok {
		return nil, reject("body: received %s; %s", jsonType(top), bodyHint)
	}
	raw, present := fields["ticks"]
	if !present {
		return nil, reject("ticks: missing; %s", bodyHint)
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, reject("ticks: received %s; %s", jsonType(raw), bodyHint)
	}
	if len(items) == 0 {
		return nil, reject("ticks: empty; %s", bodyHint)
	}
	ticks := make([]stream.Tick, len(items))
	for i, item := range items {
		tick, err := parseTick(i, item)
		if err != nil {
			return nil, err
		}
		ticks[i] = tick
	}
	return ticks, nil
}

func parseTick(i int, item any) (stream.Tick, error) {
	fields, ok := item.(map[string]any)
	if !ok {
		return stream.Tick{}, reject("ticks[%d]: received %s; %s", i, jsonType(item), tickHint)
	}
	symbol, ok := fields["symbol"].(string)
	if !ok || !strings.HasPrefix(symbol, evalPrefix) || len(symbol) == len(evalPrefix) {
		return stream.Tick{}, reject("ticks[%d].symbol: %s; %s", i, received(fields, "symbol"), symbolHint)
	}
	price, ok := fields["price"].(float64)
	if !ok || price <= 0 || math.IsInf(price, 0) {
		return stream.Tick{}, reject("ticks[%d].price: %s; %s", i, received(fields, "price"), priceHint)
	}
	text, _ := fields["timestamp"].(string)
	at, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return stream.Tick{}, reject("ticks[%d].timestamp: %s; %s", i, received(fields, "timestamp"), timestampHint)
	}
	at = at.UTC().Truncate(time.Millisecond)
	return stream.Tick{Symbol: symbol, Price: price, At: at, Bucket: at}, nil
}

func reject(format string, args ...any) *rules.InvalidError {
	return &rules.InvalidError{Reason: fmt.Sprintf(format, args...)}
}

func received(fields map[string]any, key string) string {
	value, present := fields[key]
	if !present {
		return "missing"
	}
	encoded, _ := json.Marshal(value)
	return "received " + string(encoded)
}

func jsonType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case float64:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	}
	return "object"
}
