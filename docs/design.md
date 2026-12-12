# Alert engine design

Implementation reference. Decisions here are final; the ADRs in `docs/adr/` give the reasons for storage, rule lookup, exactly-once and the credit budget. Go module path: `github.com/rebase-master/hackathons-twelvedata`. Go 1.24.1. Modules: `docs/dependencies.md`.

## 1. Module layout

```
main.go                         calls cmd.Execute(); nothing else
cmd/root.go                     cobra root command
cmd/serve.go                    `serve`: reads env, wires every package, runs HTTP server + workers until SIGINT/SIGTERM
app/database/repository         Store: opens SQLite (writer + reader pools), applies schema.sql, WriteTx helper
app/rules/service               Rule, Condition, Operand, registries (operand kinds, operators), Parse/validate, Evaluate (pure), Index, CRUD service, InvalidError, ErrNotFound
app/rules/repository            rules table
app/rules/controller            POST/GET/DELETE /users/:user_id/rules
app/alerts/service              Process: evaluate an event against rules, write firing state + alerts in the caller's transaction
app/alerts/repository           firing_state and alerts tables
app/alerts/controller           GET /users/:user_id/alerts
app/stream/service              Ingest: the one tick pipeline (order check, evaluation, stream_state) used by WebSocket and /eval/ticks
app/stream/repository           stream_state table
app/stream/controller           POST /eval/ticks (public, no authentication)
app/stream/worker               Twelve Data WebSocket client: subscribe, heartbeat, reconnect, forward ticks to Ingest
app/indicators/service          stream indicator registry (sma, ema, rsi, macd, bbands, roc): parameter specs and incremental math (§11)
app/marketdata/service          Twelve Data REST client: limiter (610/min), response cache, in-flight sharing, 429 handling
app/daily/service               daily data sources registry, Days (closed candles + operand values), Backtest
app/daily/controller            GET /users/:user_id/rules/:rule_id/backtest
app/daily/worker                live evaluation of daily rules on each new closed candle
app/server/controller           gin engine: middleware chain, / (embedded index.html, the UI), /healthz, /openapi.json (embedded openapi.json), NoRoute
app/server/response             JSON error helpers used by every controller (Error, Fail: InvalidError → 400, ErrNotFound → 404, else 500)
```

Dependency direction (an arrow means "imports"; nothing imports a controller or worker except `cmd`):

```
cmd → server/controller, */controller, */worker, all services, database/repository
rules/controller → rules/service → rules/repository → database/repository
alerts/controller → alerts/repository
alerts/service → rules/service, alerts/repository
stream/controller, stream/worker → stream/service → alerts/service, rules/service, stream/repository, database/repository
daily/controller, daily/worker → daily/service → alerts/service, rules/service, marketdata/service, database/repository
marketdata/service → standard library only
```

Errors crossing layers: `rules/service.InvalidError{Reason string}` (any 400; also used by stream and daily services) and `rules/service.ErrNotFound` (404). Controllers map them with `errors.As`/`errors.Is`; anything else is `500 {"error":"internal error"}` and is logged with slog.

Configuration (env, read only in `cmd/serve.go`): `TWELVEDATA_API_KEY` (required when `WEBSOCKET=on`, otherwise optional: without it no daily worker starts and the REST client has no key), `DB_PATH` (default `data/engine.db`; Fly sets `/data/engine.db` on the volume), `PORT` (default `8080`), `WEBSOCKET` (the WebSocket worker starts only when it is exactly `on`; `fly.toml` sets `WEBSOCKET = "on"` in `[env]`, local runs leave it unset, §8). Base URLs `https://api.twelvedata.com` and `wss://ws.twelvedata.com/v1/quotes/price` are constants in `cmd/serve.go` passed to constructors, so tests pass `httptest` URLs.

## 2. Storage

`app/database/repository/schema.sql`, embedded and executed on every start (all statements are `IF NOT EXISTS`):

```sql
CREATE TABLE IF NOT EXISTS rules (
    rule_id    TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    name       TEXT NOT NULL,
    symbols    TEXT NOT NULL,
    condition  TEXT NOT NULL,
    mode       TEXT NOT NULL CHECK (mode IN ('stream', 'daily')),
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS rules_by_user ON rules (user_id, created_at);

CREATE TABLE IF NOT EXISTS firing_state (
    rule_id   TEXT NOT NULL REFERENCES rules (rule_id) ON DELETE CASCADE,
    symbol    TEXT NOT NULL,
    last_true INTEGER NOT NULL,
    prev      TEXT NOT NULL,
    last_at   TEXT NOT NULL,
    fired     INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (rule_id, symbol)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS alerts (
    alert_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id      TEXT NOT NULL,
    user_id      TEXT NOT NULL,
    symbol       TEXT NOT NULL,
    triggered_at TEXT NOT NULL,
    detected_at  TEXT NOT NULL,
    vals         TEXT NOT NULL,
    firing       INTEGER NOT NULL,
    UNIQUE (rule_id, symbol, firing)
);
CREATE INDEX IF NOT EXISTS alerts_by_user ON alerts (user_id, detected_at, alert_id);

CREATE TABLE IF NOT EXISTS stream_state (
    symbol  TEXT PRIMARY KEY,
    last_ts TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS candle_state (
    symbol   TEXT NOT NULL,
    interval TEXT NOT NULL,
    state    TEXT NOT NULL,
    PRIMARY KEY (symbol, interval)
) WITHOUT ROWID;
```

- `symbols` is a JSON array; `condition` is the condition JSON exactly as received (compacted), returned by `GET /rules`; `mode` is the classification of §5.
- `prev` is JSON `{"<leaf path>": [left, right]}` (see §3). `last_true` is 0/1. `last_at` is the time of the last evaluated tick or candle. `fired` is the number of times this rule has fired on this symbol.
- `vals` is JSON `{"<operand key>": number}`, returned as `values`.
- `firing` is the value of `firing_state.fired` after the increment that produced the alert (1 for the first firing). `UNIQUE (rule_id, symbol, firing)` is the exactly-once key (ADR 0003); `triggered_at` is not part of it.
- Every time column uses one fixed-width UTC layout `2006-01-02T15:04:05.000Z` (constant `TimeLayout` in `app/database/repository`), so string comparison is time comparison. Daily candles use `YYYY-MM-DDT00:00:00.000Z`.
- `candle_state` holds the open candle per (symbol, interval) (level 4, any symbol including `EVAL:`); the `candles` table of closed candles is in §11.6 and in `schema.sql`; both are `IF NOT EXISTS`, so no migration is needed. Indicator state is not stored: it is replayed from `candles`.
- The API response cache is in memory, not persisted (§9): after a restart it refills at a cost of one credit per distinct request.
- `rule_id`: 16 lowercase hex characters from `crypto/rand`. `alert_id`: the integer primary key, rendered as a JSON string.

Pragmas, set through the modernc DSN (`file:<path>?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)`):

- `journal_mode=WAL`: readers never block the writer.
- `synchronous=NORMAL`: in WAL mode a commit appends to the WAL file before `COMMIT` returns; it is fsynced only at checkpoints. A `kill -9` cannot lose a committed transaction because the bytes are already in the OS page cache, which survives the process. Only host power loss can lose the most recent commits. `FULL` would add an fsync per tick for no gain against the tested failure.
- `busy_timeout=5000`, `foreign_keys=ON` (needed for the cascade).

Single writer: `Store` holds two `*sql.DB` on the same file. `Write` has `SetMaxOpenConns(1)` and its DSN adds `_txlock=immediate`; `Read` has `SetMaxOpenConns(4)` and adds `_pragma=query_only(1)`. All writes go through `func (s *Store) WriteTx(ctx context.Context, fn func(*sql.Tx) error) error` (begin, fn, commit or rollback). Because the writer pool has one connection, concurrent writers queue in `database/sql`, never on `SQLITE_BUSY`. Reads that must see in-flight state (firing state, stream state) are done on the `*sql.Tx` passed to `fn`.

## 3. Evaluation contract

### Types (`app/rules/service`)

```go
type Mode int // ModeAny (value, price), ModeStream (stream-interval indicator), ModeDaily (1day indicator, field)

type Operand struct {
    Kind   string            // registry name: "value", "price", "indicator", "field"
    Key    string            // canonical key into Values; "" for "value"
    Const  float64           // "value" only
    Mode   Mode
    Source string            // daily data source name (§7); "" for "value"
    Params map[string]string // indicator: name, interval, output and API parameters; field: path
}

type Operator struct {
    Name      string
    NeedsPrev bool
    Holds     func(prev, cur Pair) bool
}

type Pair struct{ Left, Right float64 }

type Condition struct {
    Path  string // JSON path of this node, e.g. "condition.all[1].any[0]"
    All   []Condition
    Any   []Condition
    Left  *Operand
    Op    *Operator
    Right *Operand
}

type Values map[string]float64 // operand key → current value; a missing key is "undefined"

type State struct {
    True bool
    Prev map[string]Pair // leaf Path → both operand values at the previous evaluation
}

func (c Condition) Evaluate(prev State, v Values) (next State, fired bool, used Values)
func (c Condition) Seed(v Values) State // Evaluate(State{}, v) with True forced to false
```

Operand keys: `price` → `"price"`; `field` → `"field:" + path`; `indicator` → `"indicator:" + name + "/" + interval + "?" + k=v` pairs of every other parameter sorted by key and joined by `&`, numbers formatted with `strconv.FormatFloat(f, 'f', -1, 64)` (e.g. `indicator:rsi/1day?time_period=14`). Equal operands in different rules share a key, so one fetched value serves all of them.

### Evaluate

1. A leaf resolves each side: `value` → `Const`; any other kind → `v[Key]`. If either side is undefined, the leaf is false and its Path is omitted from `next.Prev`.
2. Both sides defined: `cur = Pair{left, right}`; `next.Prev[Path] = cur`. If `Op.NeedsPrev` and `prev.Prev[Path]` is absent, the leaf is false; otherwise the leaf is `Op.Holds(prev.Prev[Path], cur)` (`gt/gte/lt/lte` ignore `prev`).
3. `all` is true iff every child is true; `any` iff at least one is. Every child is evaluated (no short-circuit) so every leaf's `Prev` stays current.
4. `next.True` is the root result; `fired = next.True && !prev.True`. A (rule, symbol) with no stored state starts from `State{}`, so an always-true rule fires on its first evaluation and `crosses_*` is false on it.
5. `used` holds every defined non-constant operand value (by key); it becomes the alert's `values`.

Undefined leaves (no previous value, missing field path, indicator not warm, data source error) are therefore plain false; there is no third truth value. A rule that is false because data is missing fires as soon as data appears and the condition holds.

`crosses_above.Holds`: `prev.Left <= prev.Right && cur.Left > cur.Right`. `crosses_below.Holds`: `prev.Left >= prev.Right && cur.Left < cur.Right`. "Previous" is the same leaf at the previous evaluation of this (rule, symbol): the previous tick of the symbol in stream mode (for a stream indicator, its value as of that tick), the previous closed candle in daily mode.

### Process (`app/alerts/service`) — the one function every source calls

```go
type Event struct {
    Symbol string
    At     time.Time
    Daily  bool
    Values rules.Values
    Seed   rules.Values // daily only: values of the candle before At; nil if none
}

func (s *Service) Process(ctx context.Context, tx *sql.Tx, ev Event, rs []rules.Rule) error
```

Callers: `stream/service.Ingest` (WebSocket and `/eval/ticks`, `Daily=false`) and `daily/worker` (`Daily=true`). `rs` is `index.Rules(ev.Symbol)`; Process keeps rules whose mode matches the event (`stream` rules for ticks, `daily` rules for candles). For each kept rule, inside `tx`:

1. `SELECT last_true, prev, last_at, fired FROM firing_state WHERE rule_id=? AND symbol=?`.
2. Skip the rule if `ev.Daily` and the row exists and `ev.At <= last_at`: a daily candle at or before the last evaluated one is never evaluated again. Tick events are never skipped: Ingest rejects a tick strictly older than the previous tick of its symbol, and a tick with exactly the previous timestamp is accepted and evaluated like any other.
3. Starting state: the row if present (`fired` from it); else `Seed(ev.Seed)` when `ev.Daily && ev.Seed != nil`; else `State{}`; `fired = 0` without a row.
4. `next, isFiring, used := rule.Condition.Evaluate(start, ev.Values)`.
5. If `isFiring`: `fired = fired + 1` and `INSERT INTO alerts (rule_id, user_id, symbol, triggered_at, detected_at, vals, firing) VALUES (..., fired)` with `triggered_at = ev.At`, `detected_at = time.Now()`. The insert has no `ON CONFLICT`: the counter makes a conflict impossible unless state was lost, so a `UNIQUE (rule_id, symbol, firing)` violation is returned as an error and rolls the whole transaction back.
6. `INSERT INTO firing_state (rule_id, symbol, last_true, prev, last_at, fired) ... ON CONFLICT (rule_id, symbol) DO UPDATE SET last_true, prev, last_at, fired`.

The caller's transaction therefore contains, for one call: for every evaluated (rule, symbol) one firing_state upsert (truth value, previous operand values, `last_at`, firing counter) and, when it fired, exactly one alert row carrying the new counter value; plus (stream only) the `stream_state` upserts and, from level 4, `candle_state` upserts. Nothing is visible until the caller commits, and either all of it commits or none of it. Backtest does not call Process; it runs `Seed`/`Evaluate` on in-memory states (§6), so all modes share the same evaluator.

## 4. Registries (`app/rules/service`)

```go
type OperandKind struct {
    Name  string
    Parse func(path string, raw json.RawMessage) (Operand, error) // returns *InvalidError
}

var operandKinds = []OperandKind{valueKind, priceKind, indicatorKind, fieldKind}
var operators = []Operator{gt, gte, lt, lte, crossesAbove, crossesBelow}
```

Order of the slices is the order listed in 400 messages. Lookups are linear over these short slices.

Daily data sources (`app/daily/service`):

```go
type Lookup func(date string) (float64, bool)
type Source func(ctx context.Context, symbol string, op rules.Operand) (Lookup, error)

var sources = map[string]Source{"price": priceSource, "indicator": indicatorSource, "field": fieldSource}
```

Stream values (level 2: `{"price": tick.Price}`; level 4: plus every stream indicator key on that symbol) are built in `stream/service`.

What a change touches:
- New operator: one `Operator` value appended to `operators`. Nothing else.
- New operand kind: one `OperandKind` (its `Parse` sets `Key`, `Mode`, `Source`) appended to `operandKinds`; if it needs daily data, one entry in `sources`; if it has a stream value, one line where stream `Values` are built.
- New daily data source (e.g. news): one `Source` function and its `sources` entry, plus the operand kind that names it.

## 5. Classification: stream or daily

An operand's mode: `value`, `price` → Any; `indicator` with interval `1min`, `5min`, `1h` → Stream; `indicator` with `1day` → Daily; `field` → Daily. The rule's mode is Daily if any operand is Daily, else Stream.

| Operands in the rule | Create | Live engine | Backtest |
| --- | --- | --- | --- |
| only `value` / `price` | 201, `stream` | every tick (WebSocket, or `/eval/ticks` for `EVAL:`) | daily closes |
| any `1day` indicator or `field` (with price/value) | 201, `daily` | daily worker, each new closed candle | daily closes |
| any stream-interval indicator (with price/value) | 201, `stream` | every tick; indicators from candles built from ticks (§11) | 400 |
| daily operand and stream-interval indicator together | 400 | — | — |
| `daily` rule with an `EVAL:` symbol | 400 | — | — |

Mixed 400 text: `condition: mixes daily operands (condition.all[0].left: indicator rsi 1day) with stream operands (condition.all[1].left: indicator rsi 5min); a rule is evaluated either on daily candles or on ticks: use interval 1day for every indicator, or remove 1day indicators and fields`. Each side lists the first offending operand's path and a short description.

EVAL 400 text: `symbols[0]: "EVAL:A" receives only /eval/ticks ticks, but condition.left (field earnings.earnings.0.surprise_prc) needs daily data; use a market symbol or only price, value and stream indicators`.

### Daily inputs (`daily/service.Days`)

```go
type Day struct { Date string; Values rules.Values }
func (s *Service) Days(ctx context.Context, symbol string, c rules.Condition) ([]Day, error)
```

- Candles: `client.Series(ctx, "time_series", S, {interval: 1day, outputsize: 400})` (§9). The client has already parsed the API's numeric strings into floats and returns rows oldest first. The API includes today's still-open candle for crypto and forex with no flag, so `Days` keeps a row only if its date is before today's date in UTC; rows dated today (UTC) or later are dropped (for stocks this drops nothing on a normal day, since their latest row is the last finished session, and drops a same-day partial row if one appears). The same cut is applied to indicator series.
- For each distinct non-constant operand key in the condition, one `Source` call (deduplicated by key); `Values[key]` is set for a date when the lookup has it.
- `priceSource`: close of the candle for the date.
- `indicatorSource`: `client.Series(ctx, name, S, {interval: 1day, outputsize: 400, <params>})` (all operand parameters except `name`, `interval`, `output`). The value for a date is the row with that date, key chosen by the output rule below. Missing date or key → undefined.
- Indicator output: the optional operand parameter `output` names the response key. Default: the indicator's first response key. Indicators with several outputs are listed in one table in `app/rules/service/registry.go`, first entry = default, and an `output` outside the list is a 400 at create:

  | Indicator | Outputs (default first) |
  | --- | --- |
  | `macd` | `macd`, `macd_signal`, `macd_hist` |
  | `bbands` | `upper_band`, `middle_band`, `lower_band` |

  Any other indicator has one output, named like the indicator (`rsi`, `sma`, `ema`, `roc`, ...); if `output` is given for it, it is used as the key and an unknown key is undefined at runtime (the API does not validate it either).
- `fieldSource`: the first path segment is the endpoint; `client.Document(ctx, endpoint, S)` (single-symbol, 1 credit, decoded JSON). The rest of the path is resolved against the response body; if that does not resolve, it is resolved once more under the key named like the endpoint (`body[endpoint]`), and that is the last attempt. Examples: `earnings.earnings.0.surprise_prc` → rest `earnings.0.surprise_prc` resolves at the root (`body.earnings[0].surprise_prc`); `statistics.valuations_metrics.trailing_pe` → rest `valuations_metrics.trailing_pe` fails at the root and resolves under `body.statistics`. Walk: a numeric segment on an array is an index (0 = first), any other segment on an object is a key. The leaf must be a JSON number or a string that `strconv.ParseFloat` accepts. `null`, a missing key, an out-of-range index, a non-numeric string, an object/array leaf, an error body (`ErrNoData`: `"status":"error"`, any 4xx including 403 plan errors and 404 `No earning were found`) and an empty report array all mean undefined. The same value is returned for every date. `field_test.go` has one table test per endpoint shape, built from the probe responses: `earnings` (`{meta, earnings: [...]}`), `statistics` (`{meta, statistics: {valuations_metrics: {...}, ...}}`), `income_statement` (`{meta, income_statement: [...]}` with nested objects and `null`s), `balance_sheet` and `cash_flow` (same report shape, including the empty array returned for funds).
- Report endpoints and instrument type (public case F03 expects SPY's earnings path to be missing although the live `/earnings` returns data for SPY, QQQ and VTI). One table in `app/daily/service/field.go`:

  | Report endpoints | Missing path when |
  | --- | --- |
  | `earnings`, `income_statement`, `balance_sheet`, `cash_flow` | the instrument is not a common stock |

  Source of the type: `meta.type` of the symbol's daily `/time_series` response, read from the `Type` field of the cached daily `Series` (§9), so it costs no extra credit. Exact comparison: `strings.EqualFold(strings.TrimSpace(typ), "Common Stock")`; anything else (`ETF`, `Mutual Fund`, `Physical Currency`, `Digital Currency`, ..., or no type because the series failed) makes every path on a report endpoint undefined, and the report endpoint is not called (no credit spent). Every other endpoint (`statistics`, `profile`, ...) resolves for any type. The README records this rule.
- Fixed `outputsize=400` for every daily series so backtests of any length (max 365) and the live worker share one cached response.

### Live daily rules (`daily/worker`)

Runs at start, every 10 minutes, and when a `daily` rule is created (non-blocking signal). For each symbol in `index.Symbols(daily)`: `Days(...)` (cached, so repeated runs within a day cost nothing); let `L` be the latest closed candle. For each daily rule on the symbol, the events to process are the closed candles with date after the rule's `last_at` (at most the last 5), or only `L` if the rule has no state. Each candle becomes `Event{Daily: true, At: date 00:00 UTC, Values, Seed: values of the candle before it}`, processed in date order in one `WriteTx` per symbol. A new daily rule thus fires at once if its condition holds on the latest closed candle, with `crosses_*` judged against the candle before. Credits: one call per distinct (symbol, endpoint, parameters) per daily close (§9).

### Backtest (`daily/service.Backtest`)

```go
type BacktestAlert struct { Symbol, TriggeredAt string; Values rules.Values }
func (s *Service) Backtest(ctx context.Context, r rules.Rule, days int) ([]BacktestAlert, error)
```

Always on daily closed candles, for any rule whose operands are Any or Daily. For each symbol in rule order: `Days`; the window is the last `days` closed candles; the two candles before the window prime the state: `state := Seed(D-2)`, `state, _ = Evaluate(state, D-1)` with its result discarded, then each window day in order is evaluated and every `fired` is emitted with `triggered_at = date`. A rule already true on the day before the window therefore does not fire on day 1: the window reports what a continuously running engine would have fired inside it. With fewer candles available, priming uses what exists (one candle → `Seed` only, none → no priming). `EVAL:` symbols have no candles and yield no alerts. Backtest writes nothing.

## 6. Validation and error messages

Every 400/404 body is exactly `{"error": "<reason>"}`. Reason format: `<path>: <what is wrong>; <what is allowed or an example>`. Paths use JSON notation from the request root. Validation stops at the first error, walking the body in document order (name, symbols, condition depth-first, left before op before right).

`POST /users/{user_id}/rules`:

| Case | Reason |
| --- | --- |
| broken JSON | `body: invalid JSON: <decoder error>; send an object {"name": string, "symbols": [string], "condition": object}` |
| body not an object | `body: received <json type>; send an object {"name": string, "symbols": [string], "condition": object}` |
| name not a string / > 200 chars | `name: received <type or length>; send a string of at most 200 characters` (name is optional, default `""`) |
| symbols missing or empty | `symbols: missing or empty; send 1 to 100 symbols, e.g. ["EUR/USD"]` |
| symbols > 100 | `symbols: received 140 symbols; send at most 100` |
| symbol not a string / empty / > 32 chars | `symbols[2]: received <value>; send a symbol string such as "AAPL", "BTC/USD" or "EVAL:A"` |
| duplicate symbol | `symbols[2]: "AAPL" is already listed at symbols[0]; list each symbol once` |
| condition missing | `condition: missing; send a comparison {"left": operand, "op": operator, "right": operand} or a group {"all": [...]} / {"any": [...]}` |
| node not an object | `condition.all[1]: received <json type>; send a comparison {"left","op","right"} or a group {"all": [...]} / {"any": [...]}` |
| node with both group and comparison keys, or neither, or both all and any | `condition.all[1]: has keys <keys>; a node is either {"left","op","right"} or {"all": [...]} or {"any": [...]}` |
| all/any not a non-empty array | `condition.any: received <value>; send a non-empty array of conditions` |
| nesting deeper than 16 or more than 100 comparisons | `condition: more than 16 levels of nesting` / `condition: more than 100 comparisons` |
| left/right missing | `condition.all[0].right: missing; send an operand: {"value": number}, {"price": {}}, {"indicator": {"name", "interval", ...}} or {"field": "endpoint.path"}` |
| operand not an object with exactly one key | `condition.left: received keys ["price","value"]; an operand has exactly one key: value, price, indicator or field` |
| unknown operand | `condition.left: unknown operand "vibes"; allowed: value, price, indicator, field` |
| op missing / not a string / unknown | `condition.op: unknown operator "between"; allowed: gt, gte, lt, lte, crosses_above, crosses_below` |
| value not a finite number | `condition.right.value: received "1.085" (string); send a number, e.g. {"value": 1.085}` |
| price not `{}` | `condition.left.price: received <value>; send {} (price takes no parameters)` |
| indicator not an object | `condition.left.indicator: received <value>; send {"name": "rsi", "interval": "5min", "time_period": 14}` |
| indicator name missing / not `[a-z0-9_]+` | `condition.left.indicator.name: received <value>; send a Twelve Data indicator name such as "rsi", "sma", "ema", "macd", "bbands", "roc"` |
| interval missing / unsupported | `condition.left.indicator.interval: unsupported interval "13min"; allowed: 1min, 5min, 1h (stream), 1day (daily)` |
| parameter not number/string/bool, or key not `[a-z_]+` | `condition.left.indicator.time_period: received an object; indicator parameters are numbers, strings or booleans` |
| reserved parameter | `condition.left.indicator.symbol: reserved; the engine sets symbol, apikey, outputsize, timezone and format` |
| unknown `output` for a multi-output indicator | `condition.left.indicator.output: unknown output "signal" for macd; allowed: macd, macd_signal, macd_hist (default macd)` |
| field not a string `<endpoint>.<path>` (≥ 2 segments, endpoint `[a-z_]+`, no empty segment) | `condition.left.field: received "x"; send "<endpoint>.<path>", e.g. "earnings.earnings.0.surprise_prc" or "statistics.valuations_metrics.trailing_pe"` |
| mixed modes / daily rule on `EVAL:` | texts in §5 |

Other endpoints:

| Case | Status | Reason |
| --- | --- | --- |
| `user_id` empty or > 128 chars | 400 | `user_id: received <len> characters; send 1 to 128 characters` |
| unknown rule on DELETE or backtest | 404 | `rule_id: no rule "<id>" for user "<user_id>"; list rules with GET /users/<user_id>/rules` |
| `since` not RFC 3339 | 400 | `since: received "<value>"; send an RFC 3339 time such as 2026-12-12T15:00:00Z` |
| `days` not an integer 1–365 | 400 | `days: received "<value>"; send an integer from 1 to 365` |
| backtest of a rule with a stream-interval indicator | 400 | `condition.all[1].left: indicator rsi 5min is a stream interval; backtest evaluates daily candles only, so use interval 1day` |
| ticks body broken / not an object / `ticks` not an array | 400 | `body: ...; send {"ticks": [{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}]}` |
| tick symbol missing or not `EVAL:` | 400 | `ticks[0].symbol: received "BTC/USD"; /eval/ticks accepts only symbols starting with "EVAL:"` |
| tick price missing / not a positive finite number | 400 | `ticks[0].price: received <value>; send a positive number, e.g. 1.0849` |
| tick timestamp missing / not RFC 3339 | 400 | `ticks[0].timestamp: received <value>; send an RFC 3339 time such as 2026-12-12T15:00:00.120Z` |
| out of order (against the previous tick of that symbol in the batch or stored) | 400 | `ticks[3]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick at 2026-12-12T15:00:00.480Z; send ticks of one symbol in timestamp order` |
| unknown route | 404 | `route: no route GET /x; see /openapi.json` |

Equal timestamps for one symbol are in order. Request bodies are limited with `http.MaxBytesReader` (1 MiB rules, 8 MiB ticks); exceeding it is `body: larger than <n> bytes`.

## 7. Endpoints

All responses are JSON. Times are RFC 3339 UTC with milliseconds (`2026-12-12T15:00:00.480Z`).

| Request | Success | Errors |
| --- | --- | --- |
| `POST /users/{user_id}/rules` | `201 {"rule_id": "9f2c..."}` | 400 |
| `GET /users/{user_id}/rules` | `200 {"rules": [{"rule_id", "name", "symbols", "condition", "mode", "created_at"}]}`, oldest first; unknown user → empty list | 400 |
| `DELETE /users/{user_id}/rules/{rule_id}` | `204` (no body); deletes the rule and its firing state, keeps its alerts | 400, 404 |
| `GET /users/{user_id}/alerts?since=` | `200 {"alerts": [{"alert_id", "rule_id", "symbol", "triggered_at", "detected_at", "values"}]}`, `detected_at >= since`, ordered by `detected_at, alert_id`, at most 10000; `since` optional | 400 |
| `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` | `200 {"alerts": [{"symbol", "triggered_at": "YYYY-MM-DD", "values"}]}`; `days` default 30 | 400, 404, 502 `{"error": "upstream: <message>"}` when Twelve Data fails |
| `POST /eval/ticks` | `200 {"accepted": N}` after commit; public, no authentication (an `Authorization` header is ignored) | 400 |
| `GET /` | `200` the UI: one embedded HTML page (`app/server/controller/index.html`) that calls the endpoints above | — |
| `GET /healthz` | `200 {"status": "ok"}` | — |
| `GET /openapi.json` | `200` OpenAPI 3.1 document (embedded file) describing every endpoint, the rule schema (operands, operators, intervals) and the error shape | — |

Middleware chain in `server/controller.New`: `gin.New()`, then a recovery middleware that logs the panic with slog and answers `500 {"error":"internal error"}`, then a slog request logger (method, path, status, duration). `gin.SetMode(gin.ReleaseMode)` in `serve`.

## 8. Stream pipeline

### Ingest (`app/stream/service`)

```go
type Tick struct {
    Symbol string
    Price  float64
    At     time.Time // evaluation time: triggered_at, ordering, last_at
    Bucket time.Time // candle bucketing (level 4): the API minute for live ticks; equal to At for EVAL: ticks
    Live   bool      // a WebSocket tick: a late one corrects a closed candle (§11.1)
}

func (s *Service) Ingest(ctx context.Context, ticks []Tick) (int, error)
func (s *Service) Last(symbol string) time.Time // last committed At of the symbol; zero if none
```

One `sync.Mutex` serialises Ingest. `last map[string]time.Time` caches `stream_state`, loaded at start.

1. Validate every tick before writing: `At` must not be before `last[symbol]` overlaid with earlier ticks of the same batch (equal is in order). Any failure → `*InvalidError`, nothing applied.
2. One `WriteTx`: for each tick in order, `alerts.Process(ctx, tx, Event{Symbol, At, Values: {"price": Price}}, index.Rules(Symbol))` (level 4 first updates the candle of `Bucket` and adds indicator values); then upsert `stream_state(symbol, last_ts)` once per symbol of the batch.
3. After commit, update `last`. Return `len(ticks)`.

`/eval/ticks` controller: decode, field validation (§6), then `Ingest` with the whole batch; respond after it returns. `EVAL:` ticks keep the request `timestamp` as both `At` and `Bucket`. The WebSocket worker calls the same `Ingest`.

### Live tick time

The WebSocket `timestamp` is unix seconds floored to the minute (one value for every tick of a minute). It decides the candle; the receive time is the time of the tick. Following an organiser clarification, the receive time is used as is and is not clamped into the API minute. For a price event with API minute `M = time.Unix(timestamp, 0).UTC()`, received at `r = time.Now().UTC().Truncate(time.Millisecond)` (taken by the reader goroutine when the frame is decoded):

1. `At = r` if `r > p`, else `At = p + 1ms`, where `p` is the previous `At` of the symbol: the worker's own last forwarded `At`, or `ingest.Last(symbol)` before the first tick of the symbol in this process.
2. `Bucket = M`, and the tick is marked `Live`.

So `At` is strictly increasing per symbol by at least 1 ms, a live tick never fails the ordering check (no live batch is ever rejected), and a tick after a reconnect or restart is still later than anything stored (step 1 uses the stored `last_ts`). A tick whose API minute is in the past still gets the receive time; the candle still comes from `Bucket`. `triggered_at` is the arrival time, so the latency reported for an alert is `detected_at - triggered_at`, from arrival to the commit that wrote the alert.

### WebSocket worker (`app/stream/worker`)

- Connection budget: the key allows at most 3 WebSocket connections and a 4th closes older ones. The engine uses exactly one, in the deployed process. `serve` starts the worker only when `WEBSOCKET=on` (set in `fly.toml` `[env]`); local runs leave it unset, so once the engine is deployed no local process opens a WebSocket. Tests use `httptest` servers only and never connect to Twelve Data.
- The API key goes in the `X-TD-APIKEY` request header, never in the URL (URLs end up in logs).
- Desired symbols: `index.Symbols(stream)` without `EVAL:` symbols; an `EVAL:` symbol is never sent (the server would parse `EVAL:A` as symbol `EVAL` on exchange `A` and fail it). The rules service calls a registered `func()` after every committed create/delete; the worker receives it on a buffered (size 1) channel, diffs desired vs subscribed and sends `{"action":"subscribe","params":{"symbols":"A,B,C"}}` / `{"action":"unsubscribe","params":{"symbols":"..."}}`: one comma-separated string, all changed symbols of the diff in one frame, split into frames of at most 500 symbols (far under the 1 MB frame limit and the server's limit of about 100 client events). A new symbol is subscribed within one loop iteration of the create, on the live connection; existing subscriptions are unaffected.
- Connect with a 10 s timeout; on connect subscribe all desired symbols (a new connection has no subscriptions). Send `{"action":"heartbeat"}` every 10 s (answered by `{"event":"heartbeat","status":"ok"}`). If no message arrives for 30 s, or a read/write fails, close and reconnect after 1 s, doubling to at most 5 s, reset on success. At start it connects immediately, so the stream is live a few seconds after a restart (well inside 30 s).
- A reader goroutine decodes messages; `{"event":"price","symbol","price","timestamp"}` (`price` is a JSON number) becomes `(symbol, price, M, r)` on a buffered channel (capacity 4096; when full, the oldest is dropped and logged). Identical consecutive prices are normal and are all processed. `subscribe-status` / `unsubscribe-status`: `status` is `ok` or `warning`; every entry of `fails` (may be `null` or empty) is logged at warn with its symbol and removed from the subscribed set, so the next diff retries it after the next create/delete. `heartbeat` events are logged at debug.
- The main loop drains up to 256 queued events, turns each into a `Tick` with the time rule above, and calls `Ingest` once; an Ingest error is logged and the batch is dropped.
- WebSocket usage is counted by Twelve Data separately from the 610 REST credits and never goes through the limiter.

## 9. Credit limiter and cache (`app/marketdata/service`)

```go
type Row struct {
    Date   string             // "YYYY-MM-DD" for 1day, "YYYY-MM-DD HH:MM:SS" (UTC) intraday
    Values Fields             // every numeric string of the row, parsed once; non-numeric entries omitted
}

type Series struct {
    Type string // meta.type, e.g. "Common Stock", "ETF", "Digital Currency"
    Rows []Row  // oldest first
}

func (c *Client) Series(ctx context.Context, endpoint, symbol string, params url.Values) (Series, error) // time_series and indicators; batched
func (c *Client) Document(ctx context.Context, endpoint, symbol string) (any, error)                     // fundamentals, press_releases; single-symbol
var ErrNoData = errors.New("no data") // the API answered with an error for this symbol (other than 429)
```

Measured cost: every REST request costs 1 credit, including requests answered with 4xx (only a plain-text `404 page not found` for an unknown path is free). A multi-symbol request (`symbol=A,B,C`, at most 120 symbols; 121+ is HTTP 414) to `/time_series` or an indicator costs 1 credit in total. Fundamentals endpoints are single-symbol (a multi-symbol call is a 404), so they are the real credit cost.

- Limiter: 610 credits per wall-clock minute. `Acquire(ctx, urgent)` blocks until a credit is free in the current minute (background callers may use only 549 of the 610; the last 61 are the reserve for interactive calls, §9 "Reserve"); the local counter resets at each minute boundary. Every response that carries `Api-Credits-Left` raises the counter to `610 - Api-Credits-Left` when that is higher than the local count, and ignores responses to requests sent in an earlier minute; it never lowers the count, because a late response with a higher remaining count would give credits back and the minute would pass 610 (`Limiter.Sync`). On `429` (HTTP status, or body `"code": 429`) the limiter marks the minute spent and every caller waits for the next minute boundary; the call is then sent again, at most 3 attempts in all. Nothing retries immediately.
- Batching: `Series` calls with the same (endpoint, params) wait up to 100 ms in a pending group and are sent as one call with up to 120 comma-joined symbols (a full group is sent at once). The daily worker and backtests issue their `Series` calls for all symbols concurrently, so daily fetches land in the same groups. The response is a JSON object keyed by symbol as requested when it holds several symbols; decide the shape by the body, not by the request: a top-level `meta`/`values`/`status` means single-symbol. Each symbol's part is parsed and cached separately; a part with `"status":"error"` is `ErrNoData` for that symbol only.
- Parsing once: `/time_series` and indicator numbers arrive as JSON strings; the client parses them with `strconv.ParseFloat` when the response arrives and caches the parsed `Series`, so no caller sees a string. Daily rows dated today (UTC) or later are cut by `daily/service.Days` (§5), the only consumer of daily series.
- Intraday: every request with an interval other than `1day` gets `timezone=UTC` added by the client (forex intraday otherwise comes in UTC+11); rows are parsed as UTC, and a bar whose end (start + interval) is after now is dropped.
- Instrument type: `Series.Type` is `meta.type` of the response. `daily/service/field.go` reads it from the cached daily `time_series` request that `Days` makes (same key, so no extra credit); there is no separate `Type` method.
- Reserve: `marketdata.Background(ctx)` marks a caller as background (the daily worker). Background acquisitions may take credits only up to `610 - 61` in a minute and re-check once a second; an interactive caller that joins a background fetch already in flight promotes it, and it may then use the whole limit. Without this, a backtest issued while hundreds of fundamentals calls were queued waited about three minutes (`app/marketdata/service/priority.go`).
- Errors: a body with `"status":"error"` (any HTTP status, including per-symbol objects inside an HTTP 200 batch) or a non-JSON body is `ErrNoData` and is cached like data, because asking again would cost another credit. Network errors and 5xx are not cached. 414 cannot happen (groups are capped at 120).
- Cache key: `endpoint + "?" + params.Encode() + "&symbol=" + symbol` (per symbol, so a batch fills one entry per symbol and later single lookups hit it; the API key is only on the outgoing request). Entries hold the parsed value or `ErrNoData` and an expiry; expired entries are removed when read and by a sweep every 10 minutes, so memory is bounded by the distinct requests of one day.
- Expiry: daily series → the next 00:00 UTC, when today's candle becomes closed; intraday series → end of the newest bar + interval; documents → `now + 12h`; `ErrNoData` → the same expiry as the endpoint's data.
- In-flight sharing: a `map[key]*call` under a mutex; concurrent calls for one key wait on the first call's result. Hundreds of rules on one symbol cost one call per distinct (endpoint, parameters) per day, and thousands of symbols with the same daily indicator cost one call per 120 symbols, shared by the live worker and every backtest.
- Daily budget example: 3000 symbols with price + `rsi 14` + `sma 20` = 3 × 25 batched calls = 75 credits per day. Fundamentals add 1 credit per (symbol, endpoint) per 12 h, and report endpoints are never called for non-common-stock instruments.
- WebSocket subscriptions do not go through the limiter.

## 10. Build order

Each chunk is written test-first with `testing` only, ends with `gofmt`, `golangci-lint run` and `go test -race ./...` clean, and is committed on its own. File names are relative to the repo root.

Done on `main`: condition core (`app/rules/service/{registry,condition,evaluate}.go` and tests), storage and rules persistence (`app/database/repository/{schema.sql,store.go}`, `app/rules/repository`), rules API (`app/rules/service/rules.go`, `app/rules/controller`, `app/server/controller/router.go`, `app/server/response`), `cmd/root.go`, `cmd/serve.go`, `main.go`, `app/server/controller/openapi.json`, `Dockerfile`, `fly.toml`.

**Level 2: stream (remaining)**

4. Firing and alerts, with the counter: `app/alerts/repository/alerts.go` (firing_state get/upsert including `fired`, alert insert with `firing`, list since), `app/alerts/repository/alerts_test.go` (second insert of the same (rule, symbol, firing) fails), `app/alerts/service/process.go`, `app/alerts/service/process_test.go` (fires once and `fired` becomes 1; re-arm fires again with `firing` 2; event at or before `last_at` changes nothing; mode filter; daily seed; a failing alert insert rolls back the state), `app/alerts/controller/alerts.go` (GET alerts, `since`, wired in `cmd/serve.go`).
5. Tick pipeline: `app/stream/repository/state.go`, `app/stream/service/ingest.go` (Ingest, Last), `app/stream/service/ingest_test.go` (all-or-nothing on out-of-order, equal timestamps accepted, alerts committed before return, replaying a committed batch adds no alert), `app/stream/controller/ticks.go` (decode, validation, `{"accepted": N}`), `app/stream/controller/ticks_test.go` (no token needed, every tick 400, alerts readable right after 200).
6. WebSocket worker: `app/stream/worker/clock.go` (the ordering rule of §8 as a pure function), `app/stream/worker/clock_test.go` (receive time kept as is, equal and earlier receive times, seeding from `Last`), `app/stream/worker/websocket.go`, `app/stream/worker/websocket_test.go` (`httptest` server using `websocket.Accept`: `X-TD-APIKEY` header, subscribes on connect in one frame, subscribes a new symbol, never sends `EVAL:`, handles `fails`, reconnects and resubscribes, forwards prices), plus the `WEBSOCKET=on` switch in `cmd/serve.go` and `fly.toml`.

**Level 3: restart**

7. `app/stream/service/restart_test.go` (close and reopen the Store: rules, firing counters and stream order survive; replayed ticks add no alert; first live tick after restart is later than the stored `last_ts`), `app/rules/service/index_test.go` (index rebuilt from the table at start), README sections "How duplicate alerts are prevented" and "Restart". Verify on Fly with `run_evals.py --save-state` / `kill -9` / `--after-restart`.

**Level 1: daily data**

8. REST client: `app/marketdata/service/limiter.go`, `app/marketdata/service/limiter_test.go` (610 per minute, correction from `Api-Credits-Left`, 429 blocks to next minute, with an injected clock `func() time.Time`), `app/marketdata/service/client.go` (Series with string parsing and `timezone=UTC` for intraday, Document, Type, cache, in-flight sharing, ErrNoData for error bodies and non-JSON 404), `app/marketdata/service/client_test.go` (httptest: one upstream call for concurrent identical requests, expiry, numeric strings parsed, apikey sent but not in the cache key). Batching is added in chunk 12; until then every `Series` call is sent alone.
9. Daily inputs and backtest: `app/daily/service/sources.go` (price, indicator), `app/daily/service/days.go` (today-UTC cut, Days), `app/daily/service/backtest.go`, `app/daily/service/backtest_test.go` (fixtures cut from `evals/public_candles.json` served by httptest: D01–D13 expectations, priming, stream-interval 400).
10. Endpoint and live worker: `app/daily/controller/backtest.go`, `app/daily/controller/backtest_test.go`, `app/daily/worker/daily.go`, `app/daily/worker/daily_test.go` (new rule fires on latest candle once, catch-up after downtime, no repeat on rerun).

**Level 6: fundamentals**

11. `app/daily/service/field.go` (fieldSource: endpoint segment, rest resolved at the root then once under the endpoint-named key; report-endpoint table checked against `client.Type`), `app/daily/service/field_test.go` (one table test per endpoint shape: `earnings`, `statistics`, `income_statement`, `balance_sheet`, `cash_flow`; each with array index, out-of-range index, null, numeric string, non-numeric string, error body, empty report array; an `ETF` with earnings data present → undefined and no upstream call), add `"field"` to `sources`; extend `backtest_test.go` with F01–F03 using the `earnings` fixtures in `evals/public_candles.json` (SPY served with earnings data and `meta.type` `ETF`, expecting no alerts).

**Levels 5 and 7: scale and credits**

12. Credits at scale (as built): batching is in `app/marketdata/service/client.go` (pending groups by (endpoint, params), 100 ms / 120 symbols, split of the keyed response into per-symbol parsed cache entries, per-symbol error objects) with tests in `client_test.go`; `app/daily/service/parallel.go` (`Each`) runs calls concurrently (256 at a time inside `daily/service`; the worker's pass over symbols uses `maxParallel = 16384` in `daily/worker/daily.go`, so the limiter paces the work and every symbol joins its batch within the 100 ms window); `limiter.go` and `priority.go` hold the reserve; `app/daily/worker/load_test.go` runs the 3,000-rule scenario against a fake provider on a virtual clock.
13. Stream at scale (as built): there is no firing-state cache; `Process` reads and writes `firing_state` inside the transaction, which measured fast enough (one tick of a 1,000-rule symbol 22.7 ms). `app/stream/service/ingest_bench_test.go` and `scale_test.go` hold the benchmark and the symbol-isolation test.

Level 4 (stream indicators) is designed in §11 with its own build order. Level 8 news source: `GET /press_releases?symbol=S&outputsize=N` (single-symbol, 1 credit; items newest first with a stable string `id`, `datetime` RFC 3339, `title`; empty for crypto and forex); a news rule fires once per new `id`. No further design yet.

## 11. Level 4: indicators on the stream

Candles are built from ticks inside `Ingest`; indicators are updated on each closed candle; their values join `Values` before the existing `alerts.Process`. Nothing else evaluates rules.

### 11.1 Candles (`app/stream/service/candles.go`)

```go
type Candle struct {
    Start                  time.Time
    Open, High, Low, Close float64
}
```

- Intervals and spans: `1min` = 1 min, `5min` = 5 min, `1h` = 1 h. Bucket start = `tick.Bucket.UTC().Truncate(span)`; `time.Truncate` counts from the zero time, so these buckets align to UTC (`:00`, `:05`, ..., the full hour). Live ticks have `Bucket` = API minute and `EVAL:` ticks `Bucket` = their own timestamp (§8, unchanged).
- Open candle per (symbol, interval): first tick of a bucket sets `Open = High = Low = Close = price`; later ticks of the bucket update `High`, `Low`, `Close`. A tick whose bucket start is after the open candle's start closes the open candle (it becomes a closed candle) and opens a new one with that tick. A tick whose bucket start is before the open candle's start is handled per interval and depends on its source. An `EVAL:` tick joins the open candle as before (it cannot be older than the previous tick, which is a `400`, so this only happens when buckets differ from timestamps). A late WebSocket event follows an organiser clarification: it is a correction to the closed candle of its bucket. `close` is set to the event price and `high`/`low` are extended to include it; the change is saved in the same transaction as the tick, and the tracked indicators of that (symbol, interval) are dropped and rebuilt by replaying the stored closed candles, so every later value reflects the corrected close. Each interval is judged on its own: for `5min` and `1h` the bucket may still be the open candle, which is an ordinary update; where the bucket is older than the open candle and a closed candle exists for it the candle is corrected; where none exists (a gap, or pruned) nothing is created or corrected. The open candle of a later bucket is not touched by a correction. In every case the event is still evaluated as a normal price tick, with `triggered_at` the arrival time and indicator operands read after the correction. If the transaction fails, the symbol's in-memory candles and indicators are dropped and reloaded from the database. The same rule closes live and `EVAL:` candles: a candle closes only when the first tick of a later interval arrives, never on a timer.
- Gaps: intervals with no tick produce no candle. The API does not create bars for intervals without trades either (forex has no weekend bars), and indicators count candles, not clock intervals, so a synthetic flat candle would shift every value. The next candle after a gap simply follows the previous one.
- Which pairs: every symbol that receives ticks keeps candles for all three intervals, from its first tick. Building costs O(1) per tick per interval and makes a rule created later see the history it would have had (for `EVAL:` symbols that is the only history there is). Indicator states (§11.3) exist only for operand keys referenced by current stream rules.
- Closed candles live in the database, not in memory: at most 2000 per (symbol, interval). The longest accepted period is 200 (§11.2); the longest lookback is `macd` with `slow_period + signal_period - 1 ≤ 399` candles, and 2000 candles leave at least 1600 candles of convergence for the smoothed indicators, where the weight of the seed is at most `(1 - 1/200)^1600 ≈ 3e-4` (Wilder `rsi`, the slowest), far inside 0.5%. Memory per symbol is three open candles plus the indicator states.

### 11.2 Indicator registry (`app/indicators/service`)

A new domain with only a service package, imported by `rules/service` (validation) and `stream/service` (computation); it imports nothing from `app/`.

```go
type Indicator interface {
    Update(x float64)       // x: the series_type value of one closed candle
    Value() (float64, bool) // false until enough candles
}

type Param struct {
    Name    string
    Default string
    Check   func(value string) error // returns the "<what is allowed>" part of the 400 text
}

type Spec struct {
    Name    string
    Params  []Param
    Outputs []string                                   // first is the default; one entry for single-output indicators
    New     func(p map[string]string) Indicator        // p has every Param filled with its default; p["output"] is set
}

var Specs = []Spec{sma, ema, rsi, macd, bbands, roc}
func Lookup(name string) (Spec, bool)
func Source(c Candle, seriesType string) float64 // open, high, low, close
```

`rules/service.indicatorOutputs` is removed; `IndicatorOutput` and the `output` check read `Spec.Outputs` (daily pass-through indicators keep their current behaviour: `macd`/`bbands` outputs checked, others free). A seventh indicator is one `Spec` value appended to `Specs`; nothing else changes.

Parameters (stream intervals only; `1day` indicators stay pass-through to the API with today's rules):

| Indicator | Parameters and defaults | Outputs | First value after N closed candles |
| --- | --- | --- | --- |
| `sma` | `time_period` 9, `series_type` close | `sma` | N = `time_period` |
| `ema` | `time_period` 9, `series_type` close | `ema` | N = `time_period` |
| `rsi` | `time_period` 14, `series_type` close | `rsi` | N = `time_period` + 1 |
| `macd` | `fast_period` 12, `slow_period` 26, `signal_period` 9, `series_type` close | `macd`, `macd_signal`, `macd_hist` | N = `slow_period` + `signal_period` − 1 (all three outputs at once) |
| `bbands` | `time_period` 20, `sd` 2, `ma_type` SMA, `series_type` close | `upper_band`, `middle_band`, `lower_band` | N = `time_period` |
| `roc` | `time_period` 9, `series_type` close | `roc` | N = `time_period` + 1 |

Allowed values: `time_period`, `fast_period`, `slow_period` integers 2–200 (`roc` 1–200); `signal_period` integer 1–200; `fast_period` must be less than `slow_period`; `sd` a number > 0 and ≤ 10; `ma_type` only `SMA` (case-insensitive); `series_type` one of `open`, `high`, `low`, `close`; `output` one of `Outputs`. Numbers arrive as the canonical strings `parseParams` already produces.

Formulas (TA-Lib conventions, which the API follows). `x_1, x_2, ...` are the series values of closed candles, oldest first; `t` is the latest.

- `sma(n)`: `mean(x_{t-n+1..t})`. Ring buffer of n values and a running sum: O(1).
- `ema(n)`: `k = 2/(n+1)`. At `t = n`: `e = mean(x_1..x_n)`. After: `e = e + k·(x_t − e)`. Buffer only until seeded: O(1).
- `rsi(n)`: `d_t = x_t − x_{t−1}`, `g = max(d,0)`, `l = max(−d,0)`. At `t = n+1`: `G = mean(g_2..g_{n+1})`, `L = mean(l_2..l_{n+1})`. After: `G = (G·(n−1) + g_t)/n`, `L = (L·(n−1) + l_t)/n`. Value `100·G/(G+L)`, and `0` when `G+L = 0` (TA-Lib). O(1).
- `macd(f, s, sig)`: slow EMA `k_s = 2/(s+1)` seeded at `t = s` with `mean(x_1..x_s)`; fast EMA `k_f = 2/(f+1)` seeded at the same candle `t = s` with `mean(x_{s−f+1}..x_s)` (TA-Lib aligns both EMAs to start at the slow seed; earlier values do not enter the fast EMA). From `t = s` on, both EMAs update on every candle and `m_t = fast − slow`. Signal: EMA of `m` with `k = 2/(sig+1)`, seeded with `mean(m_s..m_{s+sig−1})` at `t = s+sig−1`. Outputs from that candle: `macd = m_t`, `macd_signal = signal`, `macd_hist = m_t − signal`. O(1) after a buffer of `s` values.
- `bbands(n, sd)`: `mid = mean(x_{t−n+1..t})`, `σ = sqrt(mean(x²) − mid²)` over the same window (population; clamp a negative radicand to 0), `upper = mid + sd·σ`, `lower = mid − sd·σ`. Ring buffer with running sum and sum of squares: O(1).
- `roc(n)`: `100·(x_t − x_{t−n})/x_{t−n}`, and `0` when `x_{t−n} = 0`. Ring buffer of n+1 values: O(1).

400 texts for stream-interval indicators (`rules/service.parseIndicator`, after the interval is known to be a stream interval):

| Case | Reason |
| --- | --- |
| name not in `Specs` | `condition.left.indicator.name: "adx" is not available on stream intervals; stream indicators: sma, ema, rsi, macd, bbands, roc (or use interval 1day for any API indicator)` |
| unknown parameter | `condition.left.indicator.fast_period: not a parameter of rsi on stream intervals; allowed: time_period, series_type, output` |
| out of range / wrong type | `condition.left.indicator.time_period: received 0; send an integer from 2 to 200` |
| `series_type` | `condition.left.indicator.series_type: received "hl2"; allowed: open, high, low, close` |
| `ma_type` | `condition.left.indicator.ma_type: received "EMA"; only SMA is supported on stream intervals` |
| `sd` | `condition.left.indicator.sd: received -1; send a number greater than 0 and at most 10` |
| `fast_period >= slow_period` | `condition.left.indicator.fast_period: received 26 with slow_period 12; fast_period must be less than slow_period` |
| `output` | existing text (§5), listing `Spec.Outputs` |

The operand key is unchanged (given parameters only), so `{"name":"rsi","interval":"5min"}` and `{"name":"rsi","interval":"5min","time_period":14}` are separate keys with equal values; that costs one extra O(1) state and nothing else.

### 11.3 Indicator state and replay

`stream/service` keeps, per symbol: the three open candles and `map[operandKey]*tracked` with `tracked{interval, seriesType string; ind Indicator}`. On every closed candle of an interval, each tracked indicator of that interval gets `Update(Source(candle, seriesType))`.

A key referenced by a stream rule but not yet tracked is created on the first tick of its symbol that needs it: `Spec.New(params)`, then replay of the stored closed candles of that (symbol, interval), oldest first, through `Update` (at most 2000, one indexed `SELECT` inside the Ingest transaction). Startup, restart, a rule created after ticks, and recovery from a failed batch all use this one replay path. An indicator state is therefore a pure function of the stored closed candles and is never persisted.

### 11.4 Values at a tick

`Ingest`, per tick, inside the transaction:

1. Update the three candles (closing those whose interval ended; each closed candle is inserted (§11.6) and fed to the tracked indicators of its interval).
2. `Values{"price": price}` plus, for every stream indicator operand key in `index.Rules(symbol)`, `ind.Value()` when defined and the pair is warm (§11.5); otherwise the key is absent, so the leaf is undefined (false).
3. `alerts.Process(...)` unchanged.

So a rule sees the indicator as of the last closed candle; on the tick that closes a candle it sees the updated value together with that tick's price. Previous values for `crosses_*` are the leaf's values at the previous evaluation of the rule on that symbol (§3), i.e. the indicator as of the previous tick: an indicator-vs-constant crossing can only become true on a candle-closing tick, a price-vs-indicator crossing on any tick. No second evaluation path exists.

### 11.5 Warm-up for market symbols (`app/stream/worker/warmup.go`)

- Pairs to warm: (symbol, interval) for every stream indicator operand on a non-`EVAL:` symbol of a stream rule. `EVAL:` pairs are never warmed and count as warm from their first candle.
- When: at start for all pairs, and after every rules change for new pairs (the existing `OnChange` hook), in the warm-up goroutine, never on a request path. A pair is warmed once per process (a restart warms again, which fills the downtime gap). A failed fetch is retried after 60 s.
- Call: `client.Series(ctx, "time_series", symbol, {interval, outputsize: 2000})`. The client already adds `timezone=UTC`, parses numbers, batches up to 120 symbols per (interval, outputsize) for 1 credit, and drops the forming bar (`start + span > now`). Cost: one credit per interval per 120 symbols per process start.
- Join: `stream.Service.Warm(ctx, symbol, interval string, bars []Candle) error` takes the Ingest mutex and one `WriteTx`: upsert every bar whose start is before the open candle's start (all bars if there is no open candle) into `candles` (API bars replace locally built ones with the same start), prune to 2000, then drop the tracked indicators of that pair (they are replayed on the next tick) and mark the pair warm. Bars at or after the open candle's start are ignored, so the open candle continues from ticks with no duplicate; the API's newest closed bar ends where the local open candle starts or earlier, so there is no gap.
- Until a pair is warm, its indicator operands are undefined (the leaf is false); price leaves work as before.

### 11.6 Persistence and atomicity

New table, added to `schema.sql` with `IF NOT EXISTS` (applied on every start, so the deployed database gets it at the next deploy):

```sql
CREATE TABLE IF NOT EXISTS candles (
    symbol   TEXT NOT NULL,
    interval TEXT NOT NULL,
    start    TEXT NOT NULL,
    open     REAL NOT NULL,
    high     REAL NOT NULL,
    low      REAL NOT NULL,
    close    REAL NOT NULL,
    PRIMARY KEY (symbol, interval, start)
) WITHOUT ROWID;
```

- `candles`: one row per closed candle, inserted in the Ingest transaction of the tick that closed it (`INSERT ... ON CONFLICT DO UPDATE`), then `DELETE FROM candles WHERE symbol=? AND interval=? AND start < ?` with `start − 2000·span` (keeps at most 2000; gaps keep fewer).
- `candle_state` (existing, unchanged): the open candle per (symbol, interval), `state` = JSON `{"start":"<TimeLayout>","open":..,"high":..,"low":..,"close":..}`, upserted once per touched (symbol, interval) at the end of each Ingest batch, like `stream_state`.
- All of it commits with the firing state and alerts of the same batch, or not at all.
- Failed batch: validation still happens before any change, so a 400 touches nothing. If the transaction fails after candles changed in memory, Ingest deletes the in-memory candle and indicator state of every symbol in the batch; the next tick of such a symbol reloads its open candles from `candle_state` and replays indicators from `candles`, i.e. the last committed state.
- After `kill -9`: the same lazy load, on the first tick of each symbol. Warm flags are in memory only, so market pairs warm again.

### 11.7 Build order (level 4)

15. Indicator math: `app/indicators/service/registry.go` (Spec, Param checks, defaults, Lookup, Source), `app/indicators/service/indicators.go` (the six implementations), `app/indicators/service/indicators_test.go` (hand-computed short series: exact values and the first-defined candle count of every indicator and output; `rsi` 0 on a flat series; `roc` with a zero base; `bbands` population σ; `macd` with fast/slow alignment), `app/indicators/service/golden_test.go` with `app/indicators/service/testdata/btcusd_5min/{time_series,sma,ema,rsi,macd,bbands,roc}.json`. The fixtures are API responses for `BTC/USD`, `interval=5min`, `outputsize=1000`, `timezone=UTC`, default parameters plus `time_period=20` for `sma`/`ema`, fetched once at the same minute by the implementer with the key from `.env` (never printed or committed; strip nothing else). The test feeds the `time_series` closes oldest first and compares every API value from bar 400 on: `sma`, `bbands`, `roc` within 1e-6 relative (same window, exact); `ema`, `rsi`, `macd` within 0.1% relative, or 1e-4 of the close for `macd`/`macd_hist`/`macd_signal` (they cross zero, where a relative bound is meaningless). Bars whose datetime appears in only one file are skipped.
16. Rule validation: `app/rules/service/registry.go` (stream indicators checked against `indicators.Specs`, `indicatorOutputs` replaced by `Spec.Outputs`), `app/rules/service/condition_test.go` (every 400 of §11.2; daily `adx` still accepted), `app/server/controller/openapi.json` (stream indicator parameters).
17. Candles and storage: `app/database/repository/schema.sql` (`candles`), `app/stream/repository/candles.go` (insert/prune closed, load last N, upsert/load open), `app/stream/repository/candles_test.go`, `app/stream/service/candles.go` (builder, tracked indicators, replay, Values), `app/stream/service/candles_test.go` (bucket alignment for all three intervals, close on first tick of a later bucket, late tick, gaps create nothing, replay equals continuous updates).
18. Ingest integration and `EVAL:` end-to-end: `app/stream/service/ingest.go` (candles in the transaction, drop state on failure), `app/stream/service/indicators_e2e_test.go` through `Ingest` with `EVAL:A`: a `sma 1min time_period 3` rule is undefined for the first 3 minutes and its `crosses_above` fires on the exact closing tick; a rule created after 10 minutes of ticks is defined on its first tick; a batch failing in the transaction leaves no candle change; reopening the Store after a batch gives the same next alerts as an uninterrupted run; `price` still fires on every tick.
19. Warm-up: `app/stream/worker/warmup.go`, `app/stream/worker/warmup_test.go` (httptest REST: one batched call for several symbols, forming bar dropped, join with an open candle without duplicate, undefined until warm, `EVAL:` never fetched), `app/stream/service/ingest.go` (`Warm`), `cmd/serve.go` (start the warm-up goroutine with the WebSocket worker).
