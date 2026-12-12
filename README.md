# Alert engine

A Go service on Twelve Data. Users create rules on market conditions (price, indicators, fundamentals, nested `all` / `any`), and the engine raises an alert when a rule becomes true: on every WebSocket tick for stream rules, and on each new daily candle for daily rules. Daily rules can also be replayed over past days with a backtest.

- Public URL: <https://alert-engine-e2e0.fly.dev> (one Fly.io machine, SQLite on a volume)
- UI: `/` (a single HTML page, no build step)
- API description: `/openapi.json` (OpenAPI 3.1, every endpoint and the rule schema)
- The organisers' task description is kept in [docs/brief.md](docs/brief.md). Design: [docs/design.md](docs/design.md). Decisions: [docs/adr/](docs/adr/).

## Levels

Levels 1, 2, 3 and the fundamentals section (level 6) are run by the public evals against the deployed URL (`python3 evals/run_evals.py --cases evals/public_cases.json --url https://alert-engine-e2e0.fly.dev`). The other levels have no public eval; their rows give what was measured and how.

| Level | Status | Evidence |
| --- | --- | --- |
| 1 Daily rules and backtest | Passing the public evals | validation 8/8, crud 5/5, daily 13/13; Level 1 pass 10/10 |
| 2 Stream | Passing the public evals | stream 9/9; Level 2 pass 15/15 |
| 3 Restart | Passing the public evals | After `flyctl machine kill`, `/healthz` answered again after 5 s; R01, R02, R03 pass; Level 3 pass 15/15 |
| 4 Indicators on the stream | Built; no public eval | `sma`, `ema`, `rsi`, `macd`, `bbands`, `roc` on `1min`, `5min`, `1h`, computed incrementally from candles built out of ticks. Golden tests compare 600 values per indicator (BTC/USD 5min, bars 400 to 1000 of an API response) with the API: worst relative difference `sma` 1.2e-15, `ema` 1.1e-10, `rsi` 1.7e-7, `macd` 1.7e-6, `macd_signal` 1.5e-6, `macd_hist` 3.8e-6, `bbands` 1.1e-10, `roc` 4.1e-6 (the API rounds to 5 decimals). Live on the deployed engine, a BTC/USD 5min `rsi` rule fired with 55.62013740806888 against the API's 55.62014 for the same bar (relative difference 4.7e-8). A hand-checked `EVAL:` series of 11 closes matched an independent calculation at every tick |
| 5 Stream at scale | Built; no public eval | Local benchmark (file SQLite, 300 users, 5,000 rules over 300 symbols plus one symbol with 1,000 rules): one tick of an ordinary symbol (17 rules) 0.52 ms, one tick of the 1,000-rule symbol 22.7 ms; sustained 301 symbols at 1 tick/s for 30 simulated seconds (9,030 ticks) p50 0.51 ms, p99 3.1 ms, max 29.5 ms. Public load check with `EVAL:` symbols: 500 rules over 50 symbols, 2,000 ticks, 831 alerts from the engine against 831 from an independent simulation (831/831) |
| 6 Fundamentals (`field`) | Passing the public evals (fundamentals 3/3) | `field` paths into `earnings`, `statistics`, `income_statement`, `balance_sheet`, `cash_flow` and any other single-symbol endpoint |
| 7 Credits at scale | Built; no public eval | Test against a fake Twelve Data on a virtual clock: 300 users, 3,000 daily rules over 2,000 instruments (600 of them `field` rules). First pass 639 credits (`time_series` 15, `rsi` 12, `sma` 12, 200 each for `statistics`, `earnings`, `income_statement`), no `429` from the fake provider, peak 549 credits in a minute, second pass 0 credits. A backtest issued while 3,016 credits of fundamentals were queued answered after 0 to 13 simulated seconds. A live check on the deployed engine with 10 stocks and 3 backtests spent 3 credits |
| 8 News | Not claimed | `field` reaches `earnings`, but the news rule (fire once per new press release) is not built |
| 9 UI | Built | Served at `/`. Create rules from templates or a builder (symbols, nested conditions, operand pickers) with live validation and the exact JSON that will be sent; lists the user's rules with a 30-day backtest per rule and delete. A feed polls `GET /users/{id}/alerts` every 4 s, with filters by rule and symbol and an unseen counter |

The credit and load numbers for levels 5 and 7 come from local benchmarks and a fake provider, not from the live API at that scale: the key allows 610 credits a minute and the engine was not run against thousands of real rules. The correctness numbers for level 4 and the public-eval counts are against the live API.

## How to run

Prerequisites: Go 1.24.1 (`.tool-versions`), Python 3 for the evals, `golangci-lint` 1.64.5 for linting, `flyctl` for deploys.

Environment (read in `cmd/serve.go`; `.env.example` lists the key):

| Variable | Default | Meaning |
| --- | --- | --- |
| `TWELVEDATA_API_KEY` | none | Twelve Data key. Without it the engine serves rules, alerts and `/eval/ticks`, but starts no daily worker and daily backtests cannot fetch candles. Required when `WEBSOCKET=on` (the process refuses to start without it) |
| `WEBSOCKET` | off | Exactly `on` starts the WebSocket worker and the stream indicator warm-up. Leave it unset locally: a key allows 3 WebSocket connections and the deployed machine uses one |
| `DB_PATH` | `data/engine.db` | SQLite file; the directory is created |
| `PORT` | `8080` | HTTP port |

The process does not read `.env` itself; load it in the shell.

```bash
set -a; . ./.env; set +a; go run . serve
```

```bash
go test -race ./...
gofmt -l .
golangci-lint run
```

Public evals against a local or deployed instance (`--only` takes `validation`, `crud`, `daily`, `fundamentals`, `stream`):

```bash
python3 evals/run_evals.py --cases evals/public_cases.json --url http://localhost:8080
python3 evals/run_evals.py --cases evals/public_cases.json --url https://alert-engine-e2e0.fly.dev
```

Deploy (from a checkout of the commit to ship; `fly.toml` sets the volume, `WEBSOCKET=on` and the restart policy `always`; the key is a Fly secret):

```bash
flyctl deploy --app alert-engine-e2e0 --ha=false
```

Restart rehearsal (level 3). The image is distroless, so there is no shell and no `kill` binary inside it; `flyctl machine kill` sends SIGKILL to the machine's process from outside, and the machine restarts by policy (`[[restart]] policy = "always"`):

```bash
python3 evals/run_evals.py --cases evals/public_cases.json --url https://alert-engine-e2e0.fly.dev --only stream --save-state state.json
flyctl machine list --app alert-engine-e2e0
flyctl machine kill <machine id> --app alert-engine-e2e0
python3 evals/run_evals.py --cases evals/public_cases.json --url https://alert-engine-e2e0.fly.dev --after-restart state.json
```

## How rules are found for a tick

`rules.Service` (`app/rules/service/rules.go`) keeps an in-memory index `bySymbol: symbol -> []Rule`, built from the `rules` table at start and updated after each create or delete has committed (ADR 0002). A rule on several symbols is listed under each of them. A tick, an `EVAL:` tick or a daily candle for symbol S calls `Rules(S)` and receives only the rules listed under S. No other symbol's rules are visited and the database is not queried to find them, so the cost of a tick grows with the rules on its own symbol, not with the total. `TestATickEvaluatesOnlyTheRulesOfItsOwnSymbol` asserts it: after ticks on some symbols, `firing_state` has rows for exactly those symbols' rules.

There is one evaluation path. `alerts.Process` (`app/alerts/service/process.go`) takes an event (symbol, time, operand values) and the rules for the symbol, keeps those whose mode matches the event (`stream` rules for ticks, `daily` rules for candles), and for each loads the stored state, evaluates the condition with `Condition.Evaluate` and writes the new state and any alert, inside the caller's transaction. Three callers feed it:

- WebSocket ticks: `stream/worker/websocket.go` turns frames into ticks and calls `Ingest`.
- `POST /eval/ticks`: `stream/controller/ticks.go` validates the body and calls the same `Ingest`.
- Daily candles: `daily/worker/daily.go` calls `Process` with `Daily: true` for each new closed candle. The worker runs at start, every 10 minutes and whenever a rule is created.

`Ingest` (`app/stream/service/ingest.go`) per tick: update the candles of the symbol, compute the values of the stream indicators the symbol's rules use, add `price`, then call `Process`. `Ingest` is the only place that does this, so WebSocket and `/eval/ticks` ticks cannot behave differently.

## How duplicate alerts are prevented

- **Edge-triggered.** `firing_state` has one row per (rule, symbol) with the last truth value. A rule fires when its condition is true and the stored value was false (`Condition.Evaluate` in `app/rules/service/evaluate.go`), so it fires again only after it has been false.
- **Per-rule firing counter.** The row also counts firings (`fired`). An alert is inserted with `firing` set to the new count under `UNIQUE (rule_id, symbol, firing)` (`schema.sql`). The key does not use `triggered_at`: two real firings can share a timestamp, and the key must not depend on time.
- **One transaction.** `Process` writes the alert and the firing state (truth value, previous operand values for `crosses_*`, `last_at`, counter) in the transaction of the caller, together with the stream state and candles of the same batch. All of it commits or none of it. A caller learns of alerts only after the commit; `POST /eval/ticks` answers after it.
- **Ordering and replay.** `Ingest` rejects a tick older than the last committed tick of its symbol (`400`), so a replayed batch of older ticks changes nothing. A tick with exactly the stored timestamp is evaluated again; it cannot add an alert unless the condition went false and true in between, because the stored truth value already says "true". A daily candle at or before the stored `last_at` is skipped before evaluation. If an insert ever collides with the unique key, the whole transaction rolls back instead of writing a duplicate.
- **`/eval/ticks` is all-or-nothing.** The whole batch is validated first (order per symbol, counting earlier ticks of the batch) and then applied in one transaction. A `400` leaves nothing behind.
- **After `kill -9`.** SQLite runs in WAL mode with `synchronous=NORMAL` (`app/database/repository/store.go`). A commit is written to the WAL file before `COMMIT` returns, so the bytes are in the operating system's page cache and survive the death of the process; the file is fsynced at checkpoints. That is enough for a process kill, which is the tested failure. It is not enough for a host power loss, which can lose the last commits; `synchronous=FULL` would cost an fsync per tick. On restart the index and `last` times are rebuilt from the tables, so replays and the first live tick compare against stored state. After three `flyctl machine kill` runs the engine answered `/healthz` again after 4.9 s, 4.9 s and 5.4 s, and the public restart checks R01 to R03 passed.
- **Live tick time.** The Twelve Data tick timestamp is floored to the minute, so it cannot order ticks. The API minute is used for the candle (`Bucket`). `triggered_at` and the order of ticks come from the engine's receive time, used as is, and forced to be at least 1 ms after the previous tick of the symbol (`Stamp` in `app/stream/worker/clock.go`). Live times are therefore strictly increasing per symbol, so no live tick is rejected and the alerts of one rule have distinct `triggered_at`; detection latency is measured from arrival to `detected_at`. This follows an organiser clarification (earlier the time was clamped into the API minute).

## How credits are spent

All REST calls go through one client (`app/marketdata/service/client.go`) and one limiter (`limiter.go`).

- **Limit.** 610 credits per wall-clock minute for the whole process. Each request takes one credit, answered with an error or not.
- **Correction.** After every response the limiter raises its count to `610 - Api-Credits-Left` if the server's count is higher; a response sent in an earlier minute is ignored. It never lowers the count, because a late response with a higher remaining count would give credits back.
- **`429`.** The minute is marked spent; every caller waits for the next minute and the request is sent again, at most three times. Nothing retries immediately.
- **Batching.** `/time_series` and indicator requests with the same endpoint and parameters wait up to 100 ms in a group and go out as one request with up to 120 comma-joined symbols for one credit. Each symbol's part is parsed and cached separately.
- **Cache.** Per symbol, keyed by endpoint and parameters without the API key. Daily series expire at the next 00:00 UTC (when the current candle becomes closed); intraday series at the end of the current bar; documents (`field` endpoints) after 12 hours. Error answers are cached like data, because asking again costs another credit. Expired entries are swept every 10 minutes. The cache is in memory, so a restart refills it.
- **In-flight sharing.** Concurrent requests for the same key wait for the first one's result. Hundreds of rules on one symbol, and every backtest, share one fetch.
- **Reserve.** Background callers (the daily worker, via `marketdata.Background`) may use 549 of the 610 credits per minute; the last 61 are for interactive calls such as a backtest. An interactive call that joins a background fetch already in flight promotes it. This is why a backtest does not wait behind a queue of fundamentals.
- **Cost.** Prices and indicators cost one credit per distinct (endpoint, parameters) per 120 symbols per day, not per rule. Fundamentals are single-symbol: one credit per (symbol, endpoint) per 12 hours, and report endpoints are not called at all for instruments that are not common stocks. A backtest of a rule on N symbols with `price` and one indicator costs about `2 * ceil(N / 120)` credits on a cold cache and nothing on a warm one (a live check with 10 stocks, `sma` and `rsi`, spent 3 credits). A daily sweep over 3,000 rules and 2,000 instruments cost 639 credits on a cold cache against the fake provider: 39 for prices and indicators and 600 for fundamentals (200 per endpoint). The stream warm-up fetches 2,000 bars per (symbol, interval) once per process start, one credit per 120 symbols.

## Semantics worth knowing

- **Stream or daily.** A rule is `daily` if any operand is a `1day` indicator or a `field`, otherwise `stream`; the mode is returned by `GET /rules`. A `daily` rule is evaluated on daily candles by the worker; a `stream` rule on every tick. Mixing daily operands with `1min`, `5min` or `1h` indicators is a `400`, and so is a daily rule on an `EVAL:` symbol. Backtest accepts rules without stream indicators (price-only rules replay on daily closes).
- **Always-true rules fire once.** The first evaluation of a (rule, symbol) starts from "not true", so an always-true rule fires once and not again.
- **`crosses_above` / `crosses_below`** need the previous values of both sides. On the first evaluation there are none, so they are false; they compare the previous evaluation of that rule on that symbol with the current one (previous tick in stream mode, previous closed candle in daily mode).
- **Equal and older timestamps on `/eval/ticks`.** Equal to the previous tick of the symbol: accepted and evaluated. Older: `400` and nothing applied. Prices must be positive.
- **Undefined operands are false.** An indicator that is not warm, a `field` path that does not resolve, or a failed data fetch makes the comparison false; there is no third truth value. The rule fires when data appears and the condition holds.
- **Report endpoints and instrument type.** For `earnings`, `income_statement`, `balance_sheet` and `cash_flow`, a `field` path counts as missing unless the instrument's `meta.type` (from its daily `/time_series`, no extra credit) is `Common Stock`. The public case F03 expects no earnings for SPY although the API returns some for ETFs. Other endpoints, such as `statistics`, resolve for any type.
- **Field paths.** `endpoint.rest.of.path`; a numeric segment on an array is an index. The rest is looked up in the response, then once under the key named like the endpoint (so `statistics.valuations_metrics.trailing_pe` works). The leaf must be a number or a numeric string.
- **Multi-output indicators.** `macd` has `macd`, `macd_signal`, `macd_hist`; `bbands` has `upper_band`, `middle_band`, `lower_band`. The `output` parameter selects one; the first is the default; an unknown output is a `400`.
- **Stream indicators** are limited to the six above, with the parameters in `docs/design.md` §11.2; `ma_type` for `bbands` is `SMA` only. A rule sees an indicator as of the last closed candle.
- **Late WebSocket events are corrections.** A WebSocket price whose API minute is older than the open candle corrects the closed candle of that minute (close set to the price, high and low extended), per interval, and the indicators of that symbol and interval are recomputed from the stored candles; nothing is created for a minute that has no candle. The event is still evaluated as a normal tick with its arrival time. `EVAL:` ticks never correct candles. This follows an organiser clarification.
- **Backtest priming.** The window is the last `days` closed candles (default 30, at most 365). The two candles before the window set the state (the earlier one seeds it, the later one is evaluated with its result discarded), so a rule already true before the window does not fire on its first day. Today's open candle is never used.

## Extending

Each addition is one entry in a registry:

- New operator: append an `Operator` to `operators` in `app/rules/service/registry.go`.
- New operand kind: append an `OperandKind` (its `Parse` sets key, mode and source) to `operandKinds` in the same file. If it needs daily data, add a `Source` to `sources` in `app/daily/service/sources.go`. If it has a stream value, add it where `Ingest` builds values (`app/stream/service/ingest.go`).
- New stream indicator: append a `Spec` (parameters, outputs, constructor) to `Specs` in `app/indicators/service/registry.go` and implement it in `indicators.go`. Validation and the stream pipeline read the registry.
- New daily data source (for example news): one `Source` function and its entry in `sources`, plus the operand kind that names it.

## Layout

| Package | Role |
| --- | --- |
| `main.go`, `cmd` | cobra root and `serve`: reads the environment, wires every package, runs HTTP and workers until SIGINT or SIGTERM |
| `app/database/repository` | SQLite store (one writer connection, a read pool), embedded `schema.sql`, `WriteTx` |
| `app/rules/{service,repository,controller}` | Rule parsing and validation, the registries, the pure evaluator, the symbol index, CRUD endpoints |
| `app/alerts/{service,repository,controller}` | `Process` (state and alert in the caller's transaction), firing state and alert tables, `GET /alerts` |
| `app/stream/service` | `Ingest`: order check, candles, indicator values, `Process`, all in one transaction |
| `app/stream/{repository,controller}` | `stream_state` and `candles` tables, `POST /eval/ticks` |
| `app/stream/worker` | Twelve Data WebSocket client (subscribe diff, heartbeat, reconnect, live tick time) and the indicator warm-up from REST bars |
| `app/indicators/service` | Stream indicator registry and incremental math |
| `app/marketdata/service` | REST client: limiter, reserve, batching, cache, in-flight sharing, `429` handling |
| `app/daily/service` | Daily data sources, closed-candle values (`Days`), `field` resolution, backtest |
| `app/daily/{worker,controller}` | Evaluation of daily rules on new closed candles, `GET .../backtest` |
| `app/server/{controller,response}` | gin engine, `/`, `/healthz`, `/openapi.json`, error helpers |

Dependencies (`go.mod`; everything else is the standard library: `log/slog`, `net/http/httptest`, `testing`, `sync`):

| Module | Why the standard library is not enough |
| --- | --- |
| `github.com/gin-gonic/gin` | HTTP routing and middleware chain (the house style required by the brief) |
| `github.com/spf13/cobra` | Subcommands for run modes (`flag` has none) |
| `modernc.org/sqlite` | A SQLite driver for `database/sql`; pure Go, so the binary is static and the image has no cgo |
| `github.com/coder/websocket` | The standard library has no WebSocket client; this one has no dependencies and has `Accept` for test servers |

Version choices are in [docs/dependencies.md](docs/dependencies.md).

## Known limits

- **One machine, one SQLite writer.** All writes go through one connection. In the local benchmark, rule creation under 300 ticks/s stayed at p99 1.3 ms; with the writer saturated by back-to-back 300-tick batches (about five times that load) rule creation took p50 159 ms, p99 209 ms, max 783 ms. Beyond that point requests queue. There is no second instance: two machines would need a different store.
- **Power loss.** See "How duplicate alerts are prevented": a process kill loses nothing; a host power loss may lose the last commits.
- **Level 8** (news) is not built.
- **Credit and load figures at scale are not live.** Levels 5 and 7 were measured with local benchmarks and a fake provider; the live API was used for correctness checks and small runs.
- **Cold cache after restart.** The response cache is in memory, so a restart spends credits again (639 at the full test scale) and the stream warm-up fetches bars again.
- **Latency of daily rules.** The daily worker runs every 10 minutes and on rule creation, so a new daily candle is seen within 10 minutes. A cold request can wait up to a minute for credits.
- **Stream indicators.** Only the six indicators, on `1min`, `5min`, `1h`; no backtest for them (`400`). State of a deleted rule's indicator is kept in memory until restart. The WebSocket price queue holds 4,096 ticks and drops the oldest when full.
- **No authentication.** The user id in the path identifies the user; `/eval/ticks` is public by design of the evals. Alert listing returns at most 10,000 alerts.
- **Time zones of the data.** Intraday requests use `timezone=UTC`; daily dates are the API's dates, and candles dated today (UTC) are dropped.
