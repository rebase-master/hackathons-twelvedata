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
