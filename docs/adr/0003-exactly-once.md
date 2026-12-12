# 0003 Exactly-once alerts as a storage property

**Context.** A rule fires when its condition becomes true and again only after it has been false, and one firing must produce exactly one alert, including across `kill -9`. If the alert and the state that decides the next firing are written separately, a crash between the two writes either loses an alert or repeats one.

**Decision.** An alert has the unique key `(rule_id, symbol, triggered_at)` and is inserted with `ON CONFLICT DO NOTHING`. It is written in the same transaction as the rule's per-symbol firing state: the last truth value of the condition and the previous operand values that `crosses_above` and `crosses_below` need. A caller learns of its alerts only after that transaction commits; `POST /eval/ticks` responds only then.

**Consequence.** After a restart the engine resumes from the last committed state: an event that was committed is never re-fired, and one that was not committed is re-evaluated from the old state. Replaying the same event cannot create a second alert because the key already exists. Two firings of one rule on one symbol at the same timestamp collapse into one alert, which the edge-triggered semantics already make unreachable within one evaluation sequence.
