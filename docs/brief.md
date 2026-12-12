# Backend track: alert engine

> Dec 12, 2026

Build an alert engine in Go for hundreds of traders: they describe events, the engine watches the market and notifies each of them exactly once. The task is deliberately bigger than 7 hours: the winner is whoever scores the most points for levels that work as intended.

## Data

Twelve Data key: REST and WebSocket, 610 credits per minute for the whole engine. [Documentation](https://twelvedata.com/docs).

- **Stream:** any instruments via [WebSocket](https://twelvedata.com/docs/websocket/ws-real-time-price), checked on every tick. On Saturday only forex and crypto trade, so that's what we test on.
- **Daily data:** any instruments on daily candles, plus fundamentals for stocks and funds. We test via `backtest` over the last 30 trading days. Only closed candles count, and a trading day is a day with a daily candle from the API for that symbol: for stocks that's US trading days, for crypto and forex every calendar day.

Every call to any endpoint costs 1 credit, including fundamentals and analyst data.

## Rule

Condition: `all` (AND), `any` (OR), or a comparison `left op right`, nested to any depth.

| Operand | Meaning |
| --- | --- |
| `{"value": 1.085}` | constant |
| `{"price": {}}` | stream: price of the latest tick; daily rules: close of the latest daily candle |
| `{"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}` | any API indicator with its parameters; percentage change over a window is `roc` |
| `{"field": "statistics.valuations_metrics.trailing_pe"}` | fundamentals: the endpoint and the path in its response |

`field` works the same for any endpoint: `statistics`, `earnings`, `income_statement`, `balance_sheet` and so on. A number in the path is an array index, and `0` is the first element, which for reports is the latest one: `earnings.earnings.0.surprise_prc`, `income_statement.income_statement.1.sales`. A `field` is the current value, so in `backtest` it's the same for every day of the window. If the path doesn't exist for a symbol, for example `earnings` for an ETF, every comparison with it is false.

An indicator with several lines picks one with `output`, the line's key in the API response `values`: `macd`, `macd_signal`, `macd_hist` for `macd`; `upper_band`, `middle_band`, `lower_band` for `bbands`. Without `output` the rule uses the first line: `macd` and `upper_band`. For an unknown `output` the engine returns `400` with a reason.

```json
{"indicator": {"name": "macd", "interval": "1day", "output": "macd_signal"}}
```

Operators: `gt`, `gte`, `lt`, `lte` compare current values. `crosses_above` and `crosses_below` are true only at the moment of crossing: on the previous tick or candle `left ≤ right`, on this one `left > right` (and the reverse). Indicators are computed on closed candles, `price` on the tick.

Intervals we test: `1min`, `5min`, `1h` on the stream, `1day` in daily rules. Others are up to you. For an unsupported interval the engine returns `400` with a reason.

A rule that mixes stream intervals with `1day` indicators or `field` is up to you: accept it with semantics you document, or return `400` with a reason. Evals don't cover it, but we look at it in review: a crash or a silently wrong result costs points.

```json
{
  "name": "EUR/USD above 1.085 with low RSI",
  "symbols": ["EUR/USD"],
  "condition": {"all": [
    {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}},
    {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}
  ]}
}
```

A rule fires when its condition becomes true, and fires again only after it has been false. One firing means exactly one alert, including after a restart. `triggered_at` is the time of the tick or candle, not the moment of detection.

## Engine API

| Request | What it does |
| --- | --- |
| `POST /users/{user_id}/rules` | create a rule, `201 {"rule_id"}` or `400` with a reason |
| `GET /users/{user_id}/rules` | list rules |
| `DELETE /users/{user_id}/rules/{rule_id}` | delete a rule |
| `GET /users/{user_id}/alerts?since=` | alerts: `alert_id`, `rule_id`, `symbol`, `triggered_at`, `detected_at`, `values` |
| `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` | what would have fired over the last N trading days: `{"alerts": [{"symbol", "triggered_at", "values"}]}` |
| `POST /eval/ticks` | feed our own ticks into the engine, see below |

### Eval ticks

We use `POST /eval/ticks` to check stream rules against a reference exactly, on ticks we choose. The engine must handle these ticks the same way as ticks from WebSocket: same candles, indicators, rule checks and alerts. A separate code path defeats the purpose.

```json
{"ticks": [
  {"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"},
  {"symbol": "EVAL:A", "price": 1.0852, "timestamp": "2026-12-12T15:00:00.480Z"}
]}
```

- Symbols starting with `EVAL:` exist only for this endpoint: they never subscribe to WebSocket, get ticks only from here, and have no warm-up from `/time_series`. Rules on them are created through the normal API.
- Time for `EVAL:` symbols is driven by tick timestamps, not the wall clock. A candle closes when the first tick of the next interval arrives. `triggered_at` is the timestamp of the tick that fired the rule.
- Ticks for one symbol come in timestamp order. An out-of-order tick returns `400` with a reason.
- Respond `200 {"accepted": N}` only after every tick in the request has been checked against rules and its alerts are saved, so we can read `/alerts` right away.
- State for `EVAL:` symbols survives a restart like everything else.
- The endpoint is public: deploy it without authentication, we call it with no token or headers beyond `Content-Type: application/json`.

Eval ticks don't replace the live stream: level 2 still needs prices from WebSocket.

### Response formats

Our checks parse exactly these shapes. Times are RFC 3339 in UTC, for example `2026-12-12T15:00:00.480Z`.

`POST /eval/ticks`:

```json
{"accepted": 2}
```

A request is all or nothing: on `400` no tick from it is applied.

Any `400`:

```json
{"error": "ticks[3]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick"}
```

`GET /users/{user_id}/alerts?since=2026-12-12T15:00:00Z` returns alerts whose `detected_at` is at or after `since`, oldest first:

```json
{"alerts": [
  {"alert_id": "a1", "rule_id": "r1", "symbol": "EVAL:A",
   "triggered_at": "2026-12-12T15:00:00.480Z", "detected_at": "2026-12-12T15:04:10.012Z",
   "values": {"price": 1.0852}}
]}
```

`values` holds the operand values at the moment of firing, in any shape you like; we don't grade it.

`GET /users/{user_id}/rules`:

```json
{"rules": [{"rule_id": "r1", "name": "...", "symbols": ["EVAL:A"], "condition": {}}]}
```

`GET /users/{user_id}/rules/{rule_id}/backtest?days=30`, with `triggered_at` set to the candle's date:

```json
{"alerts": [{"symbol": "AAPL", "triggered_at": "2026-11-11", "values": {"price": 355.63}}]}
```

AI agents will use this API too, not just people. Make it easy for them: consistent JSON, `400` reasons that say exactly what to fix, and a machine-readable description of the endpoints and rule schema (for example, OpenAPI).

## Levels

Each level has its own points, in any order. A level counts only if it fully passes our check: "partly works" scores 0. Level 1 or 2 is required.

1. **Daily data:** rules on price and indicators via REST, `all`/`any`, `backtest`.
2. **Stream:** prices from WebSocket (polling REST doesn't count), price rules, one alert per crossing, API reachable at a public URL.
3. **Restart:** after `kill -9` and relaunch, rules are still there, alerts don't repeat, the stream recovers within 30 s.
4. **Indicators on the stream:** the engine builds candles from ticks itself, computes indicators incrementally and warms them up from `/time_series`. Price-based indicators only: `sma`, `ema`, `rsi`, `macd`, `bbands`, `roc` (forex has no volume in the stream). Values match the API on the same candles within 0.5%.
5. **Stream at scale:** hundreds of users, thousands of rules, the whole market. A tick checks only the rules for its own symbol, memory is bounded, latency is under 1 s.
6. **Fundamentals** in daily rules.
7. **Thousands of instruments under load:** hundreds of users with daily rules stay within the credit limit. Daily prices are from the last trading day, fundamentals are no older than one day. On `429` (the minute's credits are used up) the engine waits for the next minute instead of retrying right away.
8. **News and earnings:** daily rules on earnings from `/earnings` through `field`, for example `earnings.earnings.0.surprise_prc`, and an alert when a symbol gets fresh news from the API. How a news rule is written is up to you, but it goes through the same rules API and fires once per news item.
9. **UI.** A thoughtful UI matters: it should be convenient for traders to use, not a raw form on top of the API. Creating a rule, seeing what's active and what has fired should be quick and obvious.

On equal points, code quality decides, then latency.

## Code

In review we look at reliability and correctness under load; on equal points, this decides.

Just as important, the code should be easy to extend: a new operand, operator or data source is added in one place without touching the rest. Fewer levels on a foundation like that beats more levels on code that will need rewriting. But no "for the future" abstractions that do nothing today.

This is how we write, and it's a plus:

- Domain layout: `app/<domain>/{controller,service,repository,worker}`. `main.go` has no logic; run modes are cobra commands.
- `gin.New()` with an explicit middleware chain.
- `log/slog`.
- Standard library before dependencies. Tests use `testing`, no testify or mock generators.
- `go test -race`, `gofmt` and `golangci-lint` with default settings pass with no errors.

## Evaluation

A script creates users and rules through the API during the day and after 19:12, then compares alerts against a reference on the same stream: misses, extras, duplicates, latency. At the demo: `kill -9` and restart. Our engineers read the code.

**Public evals.** [`evals/`](../evals/) has public test cases and `run_evals.py`, a script you can point at your engine as often as you like. It covers validation, CRUD, daily backtests, the stream and restart. We grade with a larger hidden set of the same kinds of checks: other symbols, other operators, deeper nesting. Build for the general case, not just the public cases. A level counts if it passes its hidden checks.

## Submission

Solo, Go, AI allowed. By 19:12: a public HTTPS URL, the repository and a README (how to run it, which levels you completed, how rules are found for a tick, how duplicate alerts are prevented, how credits are spent). Demo at 19:45, no slides.

Also send the full transcripts of your AI sessions, as they are: we'll study how people build with AI. They don't affect your score. Send only sessions about the task, and remove nothing but secrets and personal messages. We use them internally and don't publish them. How to export them is in [`ai-transcripts-export.md`](../ai-transcripts-export.md). Some tools only keep a conversation if you export it before you close it, so read it now.
