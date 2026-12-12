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
app/stream/controller           POST /eval/ticks with bearer auth
app/stream/worker               Twelve Data WebSocket client: subscribe, heartbeat, reconnect, forward ticks to Ingest
app/marketdata/service          Twelve Data REST client: limiter (610/min), response cache, in-flight sharing, 429 handling
app/daily/service               daily data sources registry, Days (closed candles + operand values), Backtest
app/daily/controller            GET /users/:user_id/rules/:rule_id/backtest
app/daily/worker                live evaluation of daily rules on each new closed candle
app/server/controller           gin engine: middleware chain, /healthz, /openapi.json (embedded openapi.json), NoRoute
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

Configuration (env, read only in `cmd/serve.go`): `TWELVEDATA_API_KEY` (required), `EVAL_TOKEN` (required; empty means every `/eval/ticks` call is 401), `DB_PATH` (default `data/engine.db`; Fly sets `/data/engine.db` on the volume), `PORT` (default `8080`). Base URLs `https://api.twelvedata.com` and `wss://ws.twelvedata.com/v1/quotes/price` are constants in `cmd/serve.go` passed to constructors, so tests pass `httptest` URLs.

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
    UNIQUE (rule_id, symbol, triggered_at)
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
- `prev` is JSON `{"<leaf path>": [left, right]}` (see §3). `last_true` is 0/1. `last_at` is the time of the last evaluated tick or candle.
- `vals` is JSON `{"<operand key>": number}`, returned as `values`.
- Every time column uses one fixed-width UTC layout `2006-01-02T15:04:05.000Z` (constant `TimeLayout` in `app/database/repository`), so string comparison is time comparison and the alert unique key is canonical. Daily candles use `YYYY-MM-DDT00:00:00.000Z`.
- `candle_state` is used from level 4 only (candle builder and incremental indicator state for any symbol, including `EVAL:`); it is in the schema from the start so no migration is needed.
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

func (s *Service) Process(ctx context.Context, tx *sql.Tx, ev Event, rs []rules.Rule) ([]Alert, error)
```

Callers: `stream/service.Ingest` (WebSocket and `/eval/ticks`, `Daily=false`) and `daily/worker` (`Daily=true`). `rs` is `index.Rules(ev.Symbol)`; Process keeps rules whose mode matches the event (`stream` rules for ticks, `daily` rules for candles). For each kept rule, inside `tx`:

1. `SELECT last_true, prev, last_at FROM firing_state WHERE rule_id=? AND symbol=?`.
2. Skip the rule if the row exists and `ev.At < last_at`, or if `ev.Daily` and `ev.At == last_at` (the candle was already evaluated).
3. Starting state: the row if present; else `Seed(ev.Seed)` when `ev.Daily && ev.Seed != nil`; else `State{}`.
4. `next, fired, used := rule.Condition.Evaluate(start, ev.Values)`.
5. `INSERT INTO firing_state ... ON CONFLICT (rule_id, symbol) DO UPDATE SET last_true, prev, last_at`.
6. If fired: `INSERT INTO alerts (rule_id, user_id, symbol, triggered_at, detected_at, vals) VALUES (...) ON CONFLICT (rule_id, symbol, triggered_at) DO NOTHING`; `triggered_at = ev.At`, `detected_at = time.Now()`. Return the alert only if a row was inserted.

The caller's transaction therefore contains, for one call: firing_state upserts for every evaluated (rule, symbol), the alerts that fired, and (stream only) the `stream_state` upsert and, from level 4, `candle_state` upserts. Nothing is visible until the caller commits. Backtest does not call Process; it runs `Seed`/`Evaluate` on in-memory states (§6), so all modes share the same evaluator.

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
| any stream-interval indicator (with price/value) | 201, `stream` | every tick; indicator undefined (false) until level 4 | 400 |
| daily operand and stream-interval indicator together | 400 | — | — |
| `daily` rule with an `EVAL:` symbol | 400 | — | — |

Mixed 400 text: `condition: mixes daily operands (condition.all[0].left: indicator rsi 1day) with stream operands (condition.all[1].left: indicator rsi 5min); a rule is evaluated either on daily candles or on ticks: use interval 1day for every indicator, or remove 1day indicators and fields`. Each side lists the first offending operand's path and a short description.

EVAL 400 text: `symbols[0]: "EVAL:A" receives only /eval/ticks ticks, but condition.left (field earnings.earnings.0.surprise_prc) needs daily data; use a market symbol or only price, value and stream indicators`.

### Daily inputs (`daily/service.Days`)

```go
type Day struct { Date string; Values rules.Values }
func (s *Service) Days(ctx context.Context, symbol string, c rules.Condition) ([]Day, error)
```

- Candles: `GET /time_series?symbol=S&interval=1day&outputsize=400`. A candle is closed iff its `datetime` (date) is before today's date in `meta.exchange_timezone`; open candles are dropped. Result: closed candles oldest first.
- For each distinct non-constant operand key in the condition, one `Source` call (deduplicated by key); `Values[key]` is set for a date when the lookup has it.
- `priceSource`: close of the candle for the date.
- `indicatorSource`: `GET /<name>?symbol=S&interval=1day&outputsize=400&<params>` (all parameters except `name`, `interval`, `output`). The value for a date is the `values[]` entry with that `datetime`, field `output` if given, else the field named like the indicator (`rsi`, `sma`, `macd`, ...). Missing date or field → undefined.
- `fieldSource`: `GET /<endpoint>?symbol=S` where endpoint is the first path segment; the remaining segments walk the JSON (numeric segment on an array = index, otherwise object key); the leaf must be a JSON number or a numeric string. The same value is returned for every date. API error body, missing path or non-numeric leaf → undefined for every date.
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

Every 400/401/404 body is exactly `{"error": "<reason>"}`. Reason format: `<path>: <what is wrong>; <what is allowed or an example>`. Paths use JSON notation from the request root. Validation stops at the first error, walking the body in document order (name, symbols, condition depth-first, left before op before right).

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
| reserved parameter | `condition.left.indicator.symbol: reserved; the engine sets symbol, apikey, outputsize and format` |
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
| `/eval/ticks` without a valid bearer token | 401 | `authorization: missing or invalid bearer token; send Authorization: Bearer <token>` |
| ticks body broken / not an object / `ticks` not an array | 400 | `body: ...; send {"ticks": [{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}]}` |
| tick symbol missing or not `EVAL:` | 400 | `ticks[0].symbol: received "BTC/USD"; /eval/ticks accepts only symbols starting with "EVAL:"` |
| tick price missing / not a finite number | 400 | `ticks[0].price: received <value>; send a number, e.g. 1.0849` |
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
| `POST /eval/ticks` | `200 {"accepted": N}` after commit | 400, 401 |
| `GET /healthz` | `200 {"status": "ok"}` | — |
| `GET /openapi.json` | `200` OpenAPI 3.1 document (embedded file) describing every endpoint, the rule schema (operands, operators, intervals) and the error shape | — |

Middleware chain in `server/controller.New`: `gin.New()`, then a recovery middleware that logs the panic with slog and answers `500 {"error":"internal error"}`, then a slog request logger (method, path, status, duration). The bearer check is a middleware on the `/eval` group only and compares with `crypto/subtle.ConstantTimeCompare`. `gin.SetMode(gin.ReleaseMode)` in `serve`.

## 8. Stream pipeline

### Ingest (`app/stream/service`)

```go
type Tick struct { Symbol string; Price float64; At time.Time }
func (s *Service) Ingest(ctx context.Context, ticks []Tick) (int, error)
```

One `sync.Mutex` serialises Ingest. `last map[string]time.Time` caches `stream_state`, loaded at start.

1. Validate every tick before writing: order against `last` overlaid with earlier ticks of the same batch. Any failure → `*InvalidError`, nothing applied.
2. One `WriteTx`: for each tick in order, `alerts.Process(ctx, tx, Event{Symbol, At, Values: {"price": Price}}, index.Rules(Symbol))` (level 4 first updates candles and adds indicator values); then upsert `stream_state(symbol, last_ts)` once per symbol of the batch.
3. After commit, update `last`. Return `len(ticks)`.

`/eval/ticks` controller: auth, decode, field validation (§6), then `Ingest` with the whole batch; respond after it returns. The WebSocket worker calls the same `Ingest`.

### WebSocket worker (`app/stream/worker`)

- Desired symbols: `index.Symbols(stream)` without `EVAL:` symbols. The rules service calls a registered `func()` after every committed create/delete; the worker receives it on a buffered (size 1) channel, diffs desired vs subscribed and sends `{"action":"subscribe","params":{"symbols":"A,B"}}` / `{"action":"unsubscribe",...}`. A new symbol is subscribed within one loop iteration of the create.
- Connect with a 10 s timeout; on connect subscribe all desired symbols. Send `{"action":"heartbeat"}` every 10 s. If no message arrives for 30 s, or a read/write fails, close and reconnect after 1 s, doubling to at most 5 s, reset on success. At start it connects immediately, so the stream is live a few seconds after a restart (well inside 30 s).
- A reader goroutine decodes messages; `{"event":"price","symbol","price","timestamp"}` (timestamp in unix seconds) becomes a `Tick` on a buffered channel (capacity 4096; when full, the oldest is dropped and logged). Other events (`subscribe-status`, `heartbeat`) are logged at debug, failures in `subscribe-status` at warn.
- The main loop drains up to 256 queued ticks into one `Ingest` call. It drops any tick older than the last one it forwarded for that symbol, so out-of-order WebSocket data never fails a batch; an Ingest error is logged and the batch is dropped.

## 9. Credit limiter and cache (`app/marketdata/service`)

```go
type Client struct { /* base URL, API key, http.Client, limiter, cache, in-flight map */ }
func (c *Client) Get(ctx context.Context, endpoint string, params url.Values, expiry func(body []byte) time.Time) ([]byte, error)
var ErrNoData = errors.New("no data") // the API answered with an error body other than 429
```

- Limiter: 610 credits per wall-clock minute (counter reset at each minute boundary). `Acquire(ctx)` blocks until a credit is free in the current minute. On `429` (HTTP status, or body `"code": 429`) the limiter sets the minute's counter to full, so every caller waits for the next minute boundary; the call is then sent again, at most 3 times.
- Cache key: `endpoint + "?" + params.Encode()` (the API key is added only to the outgoing request). Entries hold the body or `ErrNoData` and an expiry; expired entries are removed when read and by a sweep every 10 minutes, so memory is bounded by the distinct requests of one day.
- Expiry: `time_series` and indicators → the next midnight in `meta.exchange_timezone` of the response (UTC if absent), when today's candle becomes closed; fundamentals (`field` endpoints) → `now + 12h`; error bodies → the same expiry as the endpoint's data. Network errors and 5xx are not cached.
- In-flight sharing: a `map[key]*call` under a mutex; concurrent `Get`s for one key wait on the first call's result. Hundreds of rules on one symbol therefore cost one call per distinct (endpoint, parameters) per day, shared by the live worker and every backtest.
- WebSocket subscriptions do not go through the limiter.

## 10. Build order

Each chunk is written test-first with `testing` only, ends with `gofmt`, `golangci-lint run` and `go test -race ./...` clean, and is committed on its own. File names are relative to the repo root.

**Level 2: stream**

1. Condition core: `app/rules/service/registry.go` (operand kinds, operators), `app/rules/service/condition.go` (types, Parse, validation, mode, keys), `app/rules/service/evaluate.go` (Evaluate, Seed), `app/rules/service/condition_test.go` (every 400 reason in §6 for the rule body; keys; modes; classification table of §5), `app/rules/service/evaluate_test.go` (edge firing, re-arm, crosses with and without prev, undefined leaves, nested all/any).
2. Storage and rules persistence: `app/database/repository/schema.sql`, `app/database/repository/store.go` (Open, pragmas, WriteTx, TimeLayout), `app/database/repository/store_test.go` (file DB in `t.TempDir()`, reopen keeps data, WAL mode on), `app/rules/repository/rules.go`, `app/rules/repository/rules_test.go`.
3. Rules API: `app/rules/service/rules.go` (Service: Create/List/Delete, Index, change hook), `app/rules/service/rules_test.go`, `app/rules/controller/rules.go`, `app/rules/controller/rules_test.go` (httptest: 201/400/204/404, V01–V08 bodies, user isolation), `app/server/controller/router.go` (gin.New, middleware, healthz, NoRoute).
4. Firing and alerts: `app/alerts/repository/alerts.go` (firing_state get/upsert, alert insert, list since), `app/alerts/repository/alerts_test.go` (duplicate key ignored), `app/alerts/service/process.go`, `app/alerts/service/process_test.go` (fires once, mode filter, skip older/equal daily events, seed), `app/alerts/controller/alerts.go`.
5. Tick pipeline: `app/stream/repository/state.go`, `app/stream/service/ingest.go`, `app/stream/service/ingest_test.go` (all-or-nothing on out-of-order, alerts committed before return, equal timestamps), `app/stream/controller/ticks.go` (auth, decode, validation), `app/stream/controller/ticks_test.go` (401, every tick 400, `{"accepted": N}` then alerts readable).
6. WebSocket and wiring: `app/stream/worker/websocket.go`, `app/stream/worker/websocket_test.go` (`httptest` server using `websocket.Accept`: subscribes on connect, subscribes a new symbol, reconnects and resubscribes, forwards prices), `cmd/root.go`, `cmd/serve.go`, `main.go`.
7. Contract and deploy: `app/server/controller/openapi.json` (served by `router.go`), `Dockerfile` (static build, `CGO_ENABLED=0`), `fly.toml` (volume mounted at `/data`, `DB_PATH=/data/engine.db`, one machine, health check `/healthz`).

**Level 3: restart**

8. `app/stream/service/restart_test.go` (close and reopen the Store: rules, firing state and stream order survive; replayed ticks add no alert), `app/rules/service/index_test.go` (index rebuilt from the table at start), README sections "How duplicate alerts are prevented" and "Restart". Verify on Fly with `run_evals.py --save-state` / `kill -9` / `--after-restart`.

**Level 1: daily data**

9. REST client: `app/marketdata/service/limiter.go`, `app/marketdata/service/limiter_test.go` (610 per minute, 429 blocks to next minute, with an injected clock `func() time.Time`), `app/marketdata/service/client.go` (cache, in-flight sharing, ErrNoData), `app/marketdata/service/client_test.go` (httptest: one upstream call for concurrent identical requests, expiry, apikey not in key).
10. Daily inputs and backtest: `app/daily/service/sources.go` (price, indicator), `app/daily/service/days.go` (closed candles, Days), `app/daily/service/backtest.go`, `app/daily/service/backtest_test.go` (fixtures cut from `evals/public_candles.json` served by httptest: D01–D13 expectations, priming, stream-interval 400).
11. Endpoint and live worker: `app/daily/controller/backtest.go`, `app/daily/controller/backtest_test.go`, `app/daily/worker/daily.go`, `app/daily/worker/daily_test.go` (new rule fires on latest candle once, catch-up after downtime, no repeat on rerun).

**Level 6: fundamentals**

12. `app/daily/service/field.go` (fieldSource and JSON path walk), `app/daily/service/field_test.go` (array index, numeric strings, missing path for an ETF, error body), add `"field"` to `sources`; extend `backtest_test.go` with F01–F03 using the `earnings` fixtures in `evals/public_candles.json`.

**Levels 5 and 7: scale and credits**

13. `app/alerts/service/cache.go` (write-through in-memory firing state keyed by (rule_id, symbol), loaded lazily, updated only after commit), `app/alerts/service/cache_test.go`, `app/stream/service/ingest_bench_test.go` (thousands of rules over hundreds of symbols, tick latency well under 1 s), `app/daily/worker/daily.go` (symbols processed with bounded concurrency of 8 so the limiter, not the worker, paces credits), README section "How credits are spent".

Level 4 (stream indicators: candle builder in `app/stream/service/candles.go`, incremental `sma`, `ema`, `rsi`, `macd`, `bbands`, `roc`, warm-up from `/time_series`, `candle_state` in the Ingest transaction) and level 8 (news as a daily `Source`) are outside this order and reuse the same registries.
