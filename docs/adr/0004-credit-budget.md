# 0004 Credit budget: one central limiter with a shared cache

**Context.** The engine has 610 API credits per minute in total, every REST call costs one credit, and hundreds of users may hold daily rules on thousands of instruments. Independent callers spending credits on their own would exceed the limit and fetch the same data many times.

**Decision.** Every REST call goes through one client that owns a limiter of 610 credits per wall-clock minute and a response cache keyed by the request without the API key. Concurrent requests for the same key share one in-flight call. Daily series are cached until the next daily close of the symbol's exchange, fundamentals for at most one day. When the API answers `429`, the limiter marks the current minute as spent and every caller waits for the next minute before the request is sent again; nothing retries immediately.

**Consequence.** Credit use grows with the number of distinct (symbol, endpoint, parameters) combinations per day, not with the number of rules. A burst of demand queues instead of failing, so latency of cold daily requests can reach a minute under load. Cached data is at most one daily close old for prices and indicators and at most one day old for fundamentals.
