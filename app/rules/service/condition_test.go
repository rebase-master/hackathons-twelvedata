package service

import (
	"errors"
	"strings"
	"testing"
)

const cmp = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`

func body(symbols, condition string) string {
	return `{"name": "n", "symbols": ` + symbols + `, "condition": ` + condition + `}`
}

func TestParseRuleInvalid(t *testing.T) {
	longName := strings.Repeat("x", 201)
	tests := []struct {
		name string
		body string
		want string
	}{
		{"broken json", `{"name": `, `body: invalid JSON: unexpected end of JSON input; send an object {"name": string, "symbols": [string], "condition": object}`},
		{"body not object", `[1]`, `body: received array; send an object {"name": string, "symbols": [string], "condition": object}`},
		{"name not string", `{"name": 5}`, `name: received number; send a string of at most 200 characters`},
		{"name too long", `{"name": "` + longName + `"}`, `name: received 201 characters; send a string of at most 200 characters`},
		{"symbols missing", `{"name": "n"}`, `symbols: missing or empty; send 1 to 100 symbols, e.g. ["EUR/USD"]`},
		{"symbols empty", body(`[]`, cmp), `symbols: missing or empty; send 1 to 100 symbols, e.g. ["EUR/USD"]`},
		{"symbols too many", body("["+strings.TrimSuffix(strings.Repeat(`"A",`, 101), ",")+"]", cmp), `symbols: received 101 symbols; send at most 100`},
		{"symbol not string", body(`["A", "B", 7]`, cmp), `symbols[2]: received 7; send a symbol string such as "AAPL", "BTC/USD" or "EVAL:A"`},
		{"symbol empty", body(`[""]`, cmp), `symbols[0]: received "" (string); send a symbol string such as "AAPL", "BTC/USD" or "EVAL:A"`},
		{"duplicate symbol", body(`["AAPL", "X", "AAPL"]`, cmp), `symbols[2]: "AAPL" is already listed at symbols[0]; list each symbol once`},
		{"condition missing", `{"symbols": ["A"]}`, `condition: missing; send a comparison {"left", "op", "right"} or a group {"all": [...]} / {"any": [...]}`},
		{"node not object", body(`["A"]`, `{"all": [`+cmp+`, 5]}`), `condition.all[1]: received number; send a comparison {"left", "op", "right"} or a group {"all": [...]} / {"any": [...]}`},
		{"mixed keys", body(`["A"]`, `{"all": [], "left": 1}`), `condition: has keys ["all","left"]; a node is either {"left","op","right"} or {"all": [...]} or {"any": [...]}`},
		{"both groups", body(`["A"]`, `{"all": [], "any": []}`), `condition: has keys ["all","any"]; a node is either {"left","op","right"} or {"all": [...]} or {"any": [...]}`},
		{"no keys", body(`["A"]`, `{}`), `condition: has keys []; a node is either {"left","op","right"} or {"all": [...]} or {"any": [...]}`},
		{"empty group", body(`["A"]`, `{"any": []}`), `condition.any: received []; send a non-empty array of conditions`},
		{"group not array", body(`["A"]`, `{"all": 3}`), `condition.all: received 3; send a non-empty array of conditions`},
		{"too deep", body(`["A"]`, nest(17)), `condition: more than 16 levels of nesting`},
		{"too many comparisons", body(`["A"]`, `{"all": [`+strings.TrimSuffix(strings.Repeat(cmp+",", 101), ",")+`]}`), `condition: more than 100 comparisons`},
		{"left missing", body(`["A"]`, `{"op": "gt", "right": {"value": 1}}`), `condition.left: missing; send an operand: {"value": number}, {"price": {}}, {"indicator": {"name", "interval", ...}} or {"field": "endpoint.path"}`},
		{"right missing", body(`["A"]`, `{"left": {"price": {}}, "op": "gt"}`), `condition.right: missing; send an operand: {"value": number}, {"price": {}}, {"indicator": {"name", "interval", ...}} or {"field": "endpoint.path"}`},
		{"operand two keys", body(`["A"]`, `{"left": {"price": {}, "value": 1}, "op": "gt", "right": {"value": 1}}`), `condition.left: received keys ["price","value"]; an operand has exactly one key: value, price, indicator, field`},
		{"operand not object", body(`["A"]`, `{"left": 1, "op": "gt", "right": {"value": 1}}`), `condition.left: received number; an operand has exactly one key: value, price, indicator, field`},
		{"unknown operand", body(`["A"]`, `{"left": {"vibes": {}}, "op": "gt", "right": {"value": 1}}`), `condition.left: unknown operand "vibes"; allowed: value, price, indicator, field`},
		{"unknown op", body(`["A"]`, `{"left": {"price": {}}, "op": "between", "right": {"value": 1}}`), `condition.op: unknown operator "between" (string); allowed: gt, gte, lt, lte, crosses_above, crosses_below`},
		{"op missing", body(`["A"]`, `{"left": {"price": {}}, "right": {"value": 1}}`), `condition.op: missing; allowed: gt, gte, lt, lte, crosses_above, crosses_below`},
		{"op not string", body(`["A"]`, `{"left": {"price": {}}, "op": 4, "right": {"value": 1}}`), `condition.op: unknown operator 4; allowed: gt, gte, lt, lte, crosses_above, crosses_below`},
		{"value string", body(`["A"]`, `{"left": {"price": {}}, "op": "gt", "right": {"value": "1.085"}}`), `condition.right.value: received "1.085" (string); send a number, e.g. {"value": 1.085}`},
		{"price with params", body(`["A"]`, `{"left": {"price": {"a": 1}}, "op": "gt", "right": {"value": 1}}`), `condition.left.price: received {"a":1}; send {} (price takes no parameters)`},
		{"indicator not object", body(`["A"]`, `{"left": {"indicator": "rsi"}, "op": "gt", "right": {"value": 1}}`), `condition.left.indicator: received "rsi" (string); send {"name": "rsi", "interval": "5min", "time_period": 14}`},
		{"indicator name missing", body(`["A"]`, ind(`{"interval": "1day"}`)), `condition.left.indicator.name: received missing; send a Twelve Data indicator name such as "rsi", "sma", "ema", "macd", "bbands", "roc"`},
		{"indicator name bad", body(`["A"]`, ind(`{"name": "RSI!", "interval": "1day"}`)), `condition.left.indicator.name: received "RSI!" (string); send a Twelve Data indicator name such as "rsi", "sma", "ema", "macd", "bbands", "roc"`},
		{"interval unsupported", body(`["A"]`, ind(`{"name": "rsi", "interval": "13min"}`)), `condition.left.indicator.interval: unsupported interval "13min" (string); allowed: 1min, 5min, 1h (stream), 1day (daily)`},
		{"interval missing", body(`["A"]`, ind(`{"name": "rsi"}`)), `condition.left.indicator.interval: missing; allowed: 1min, 5min, 1h (stream), 1day (daily)`},
		{"param object", body(`["A"]`, ind(`{"name": "rsi", "interval": "1day", "time_period": {}}`)), `condition.left.indicator.time_period: received {}; indicator parameters are numbers, strings or booleans`},
		{"param key bad", body(`["A"]`, ind(`{"name": "rsi", "interval": "1day", "Time-Period": 1}`)), `condition.left.indicator.Time-Period: received 1; indicator parameters are numbers, strings or booleans`},
		{"output unknown", body(`["A"]`, ind(`{"name": "macd", "interval": "1day", "output": "signal"}`)), `condition.left.indicator.output: unknown output "signal" for macd; allowed: macd, macd_signal, macd_hist (default macd)`},
		{"output unknown bbands", body(`["A"]`, ind(`{"name": "bbands", "interval": "1day", "output": "x"}`)), `condition.left.indicator.output: unknown output "x" for bbands; allowed: upper_band, middle_band, lower_band (default upper_band)`},
		{"param reserved timezone", body(`["A"]`, ind(`{"name": "rsi", "interval": "1day", "timezone": "UTC"}`)), `condition.left.indicator.timezone: reserved; the engine sets symbol, apikey, outputsize, timezone and format`},
		{"param reserved", body(`["A"]`, ind(`{"name": "rsi", "interval": "1day", "symbol": "X"}`)), `condition.left.indicator.symbol: reserved; the engine sets symbol, apikey, outputsize, timezone and format`},
		{"field not string", body(`["A"]`, `{"left": {"field": 4}, "op": "gt", "right": {"value": 1}}`), `condition.left.field: received 4; send "<endpoint>.<path>", e.g. "earnings.earnings.0.surprise_prc" or "statistics.valuations_metrics.trailing_pe"`},
		{"field one segment", body(`["A"]`, field("x")), `condition.left.field: received "x" (string); send "<endpoint>.<path>", e.g. "earnings.earnings.0.surprise_prc" or "statistics.valuations_metrics.trailing_pe"`},
		{"field empty segment", body(`["A"]`, field("earnings..x")), `condition.left.field: received "earnings..x" (string); send "<endpoint>.<path>", e.g. "earnings.earnings.0.surprise_prc" or "statistics.valuations_metrics.trailing_pe"`},
		{"field bad endpoint", body(`["A"]`, field("Earn1.x")), `condition.left.field: received "Earn1.x" (string); send "<endpoint>.<path>", e.g. "earnings.earnings.0.surprise_prc" or "statistics.valuations_metrics.trailing_pe"`},
		{"mixed modes", body(`["A"]`, `{"all": [`+ind1("1day")+`, `+ind1("5min")+`]}`), `condition: mixes daily operands (condition.all[0].left: indicator rsi 1day) with stream operands (condition.all[1].left: indicator rsi 5min); a rule is evaluated either on daily candles or on ticks: use interval 1day for every indicator, or remove 1day indicators and fields`},
		{"daily on eval", body(`["AAPL", "EVAL:A"]`, field("earnings.earnings.0.surprise_prc")), `symbols[1]: "EVAL:A" receives only /eval/ticks ticks, but condition.left (field earnings.earnings.0.surprise_prc) needs daily data; use a market symbol or only price, value and stream indicators`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseRule([]byte(tt.body))
			var invalidErr *InvalidError
			if !errors.As(err, &invalidErr) {
				t.Fatalf("want InvalidError, got %v", err)
			}
			if invalidErr.Reason != tt.want {
				t.Fatalf("reason mismatch\n got: %s\nwant: %s", invalidErr.Reason, tt.want)
			}
		})
	}
}

func nest(levels int) string {
	s := cmp
	for i := 0; i < levels; i++ {
		s = `{"all": [` + s + `]}`
	}
	return s
}

func ind(indicator string) string {
	return `{"left": {"indicator": ` + indicator + `}, "op": "gt", "right": {"value": 1}}`
}

func ind1(interval string) string {
	return ind(`{"name": "rsi", "interval": "` + interval + `", "time_period": 14}`)
}

func field(path string) string {
	return `{"left": {"field": "` + path + `"}, "op": "gt", "right": {"value": 1}}`
}

func TestParseRuleNestingLimit(t *testing.T) {
	if _, err := ParseRule([]byte(body(`["A"]`, nest(16)))); err != nil {
		t.Fatalf("16 levels must be accepted: %v", err)
	}
}

func TestParseRuleValid(t *testing.T) {
	tests := []struct {
		name      string
		symbols   string
		condition string
		mode      Mode
	}{
		{"price and value", `["EUR/USD"]`, cmp, ModeStream},
		{"daily indicator", `["AAPL"]`, ind1("1day"), ModeDaily},
		{"stream indicator", `["EUR/USD"]`, ind1("5min"), ModeStream},
		{"field", `["AAPL"]`, field("statistics.valuations_metrics.trailing_pe"), ModeDaily},
		{"daily indicator with price", `["AAPL"]`, `{"all": [` + ind1("1day") + `, ` + cmp + `]}`, ModeDaily},
		{"eval stream", `["EVAL:A"]`, ind1("1h"), ModeStream},
		{"deep", `["A"]`, nest(4), ModeStream},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rule, err := ParseRule([]byte(body(tt.symbols, tt.condition)))
			if err != nil {
				t.Fatal(err)
			}
			if rule.Mode != tt.mode {
				t.Fatalf("mode = %v, want %v", rule.Mode, tt.mode)
			}
		})
	}
}

func TestParseRuleFields(t *testing.T) {
	rule, err := ParseRule([]byte(`{"symbols": ["A", "B"], "condition": { "left": {"price": {}}, "op": "gt", "right": {"value": 1} }}`))
	if err != nil {
		t.Fatal(err)
	}
	if rule.Name != "" || len(rule.Symbols) != 2 {
		t.Fatalf("unexpected rule %+v", rule)
	}
	if got, want := string(rule.Raw), `{"left":{"price":{}},"op":"gt","right":{"value":1}}`; got != want {
		t.Fatalf("raw = %s, want %s", got, want)
	}
}

func TestOperandKeys(t *testing.T) {
	tests := []struct {
		name    string
		operand string
		want    string
	}{
		{"price", `{"price": {}}`, "price"},
		{"field", `{"field": "earnings.earnings.0.surprise_prc"}`, "field:earnings.earnings.0.surprise_prc"},
		{"indicator with period", `{"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}`, "indicator:rsi/1day?time_period=14"},
		{"parameters sorted", `{"indicator": {"name": "macd", "interval": "1day", "slow_period": 26.5, "fast_period": 12, "series_type": "close", "flag": true}}`, "indicator:macd/1day?fast_period=12&flag=true&series_type=close&slow_period=26.5"},
		{"stream parameters sorted", `{"indicator": {"name": "macd", "interval": "5min", "slow_period": 26, "fast_period": 12, "series_type": "close"}}`, "indicator:macd/5min?fast_period=12&series_type=close&slow_period=26"},
		{"multi output", `{"indicator": {"name": "macd", "interval": "1day", "output": "macd_hist"}}`, "indicator:macd/1day?output=macd_hist"},
		{"single output free", `{"indicator": {"name": "rsi", "interval": "1day", "output": "anything"}}`, "indicator:rsi/1day?output=anything"},
		{"no parameters", `{"indicator": {"name": "obv", "interval": "1day"}}`, "indicator:obv/1day"},
		{"stream defaults", `{"indicator": {"name": "rsi", "interval": "1h"}}`, "indicator:rsi/1h"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o, err := parseOperand("condition.left", []byte(tt.operand))
			if err != nil {
				t.Fatal(err)
			}
			if o.Key != tt.want {
				t.Fatalf("key = %q, want %q", o.Key, tt.want)
			}
		})
	}
}

func TestOperandModes(t *testing.T) {
	tests := []struct {
		operand string
		want    Mode
	}{
		{`{"value": 1}`, ModeAny},
		{`{"price": {}}`, ModeAny},
		{`{"indicator": {"name": "rsi", "interval": "1min"}}`, ModeStream},
		{`{"indicator": {"name": "rsi", "interval": "5min"}}`, ModeStream},
		{`{"indicator": {"name": "rsi", "interval": "1h"}}`, ModeStream},
		{`{"indicator": {"name": "rsi", "interval": "1day"}}`, ModeDaily},
		{`{"field": "statistics.x"}`, ModeDaily},
	}
	for _, tt := range tests {
		o, err := parseOperand("condition.left", []byte(tt.operand))
		if err != nil {
			t.Fatal(err)
		}
		if o.Mode != tt.want {
			t.Fatalf("%s: mode = %v, want %v", tt.operand, o.Mode, tt.want)
		}
	}
}

func TestStreamIndicatorError(t *testing.T) {
	rule, err := ParseRule([]byte(body(`["A"]`, `{"all": [`+cmp+`, `+ind1("5min")+`]}`)))
	if err != nil {
		t.Fatal(err)
	}
	want := `condition.all[1].left: indicator rsi 5min is a stream interval; backtest evaluates daily candles only, so use interval 1day`
	if got := rule.Condition.StreamIndicatorError(); got == nil || got.Error() != want {
		t.Fatalf("got %v, want %s", got, want)
	}
	daily, _ := ParseRule([]byte(body(`["A"]`, ind1("1day"))))
	if err := daily.Condition.StreamIndicatorError(); err != nil {
		t.Fatalf("unexpected %v", err)
	}
}

func TestIndicatorOutput(t *testing.T) {
	tests := []struct {
		params map[string]string
		want   string
	}{
		{map[string]string{"name": "rsi"}, "rsi"},
		{map[string]string{"name": "macd"}, "macd"},
		{map[string]string{"name": "macd", "output": "macd_hist"}, "macd_hist"},
		{map[string]string{"name": "bbands"}, "upper_band"},
		{map[string]string{"name": "bbands", "output": "lower_band"}, "lower_band"},
		{map[string]string{"name": "ema", "output": "custom"}, "custom"},
	}
	for _, tt := range tests {
		if got := IndicatorOutput(tt.params); got != tt.want {
			t.Errorf("%v: got %q, want %q", tt.params, got, tt.want)
		}
	}
}

func TestStreamIndicatorValidation(t *testing.T) {
	const prefix = "condition.left.indicator."
	tests := []struct{ name, indicator, want string }{
		{"unknown name", `{"name": "adx", "interval": "5min"}`, prefix + `name: "adx" is not available on stream intervals; stream indicators: sma, ema, rsi, macd, bbands, roc (or use interval 1day for any API indicator)`},
		{"unknown parameter", `{"name": "rsi", "interval": "1min", "fast_period": 3}`, prefix + `fast_period: not a parameter of rsi on stream intervals; allowed: time_period, series_type, output`},
		{"period zero", `{"name": "rsi", "interval": "1min", "time_period": 0}`, prefix + `time_period: received 0; send an integer from 2 to 200`},
		{"period too large", `{"name": "sma", "interval": "1h", "time_period": 201}`, prefix + `time_period: received 201; send an integer from 2 to 200`},
		{"period fraction", `{"name": "ema", "interval": "1h", "time_period": 2.5}`, prefix + `time_period: received 2.5; send an integer from 2 to 200`},
		{"roc period one is fine but zero is not", `{"name": "roc", "interval": "1h", "time_period": 0}`, prefix + `time_period: received 0; send an integer from 1 to 200`},
		{"series type", `{"name": "sma", "interval": "5min", "series_type": "hl2"}`, prefix + `series_type: received "hl2" (string); allowed: open, high, low, close`},
		{"ma type", `{"name": "bbands", "interval": "5min", "ma_type": "EMA"}`, prefix + `ma_type: received "EMA" (string); only SMA is supported on stream intervals`},
		{"sd", `{"name": "bbands", "interval": "5min", "sd": -1}`, prefix + `sd: received -1; send a number greater than 0 and at most 10`},
		{"fast not below slow", `{"name": "macd", "interval": "5min", "fast_period": 26, "slow_period": 12}`, prefix + `fast_period: received 26 with slow_period 12; fast_period must be less than slow_period`},
		{"fast not below default slow", `{"name": "macd", "interval": "5min", "fast_period": 30}`, prefix + `fast_period: received 30 with slow_period 26; fast_period must be less than slow_period`},
		{"output", `{"name": "macd", "interval": "5min", "output": "signal"}`, prefix + `output: unknown output "signal" for macd; allowed: macd, macd_signal, macd_hist (default macd)`},
		{"single output", `{"name": "rsi", "interval": "5min", "output": "x"}`, prefix + `output: unknown output "x" for rsi; allowed: rsi (default rsi)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseRule([]byte(body(`["EVAL:A"]`, ind(tt.indicator))))
			var invalidErr *InvalidError
			if !errors.As(err, &invalidErr) || invalidErr.Reason != tt.want {
				t.Fatalf("got %v\nwant %s", err, tt.want)
			}
		})
	}
}

func TestStreamIndicatorsAreAccepted(t *testing.T) {
	for _, indicator := range []string{
		`{"name": "rsi", "interval": "5min"}`,
		`{"name": "roc", "interval": "1min", "time_period": 1}`,
		`{"name": "macd", "interval": "1h", "fast_period": 5, "slow_period": 10, "signal_period": 1, "output": "macd_hist", "series_type": "high"}`,
		`{"name": "bbands", "interval": "5min", "sd": 2.5, "ma_type": "sma", "output": "lower_band"}`,
		`{"name": "sma", "interval": "1h", "time_period": 200}`,
	} {
		if _, err := ParseRule([]byte(body(`["EVAL:A"]`, ind(indicator)))); err != nil {
			t.Errorf("%s: %v", indicator, err)
		}
	}
}

func TestDailyIndicatorsStayPassThrough(t *testing.T) {
	for _, indicator := range []string{
		`{"name": "adx", "interval": "1day", "time_period": 14}`,
		`{"name": "rsi", "interval": "1day", "time_period": 1, "whatever": "x"}`,
	} {
		if _, err := ParseRule([]byte(body(`["AAPL"]`, ind(indicator)))); err != nil {
			t.Errorf("%s: %v", indicator, err)
		}
	}
}
