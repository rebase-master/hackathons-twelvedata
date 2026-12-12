package service

import (
	"encoding/json"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

type Mode int

const (
	ModeAny Mode = iota
	ModeStream
	ModeDaily
)

func (m Mode) String() string {
	if m == ModeDaily {
		return "daily"
	}
	return "stream"
}

type Operand struct {
	Kind   string
	Key    string
	Const  float64
	Mode   Mode
	Source string
	Params map[string]string
	Label  string
}

func (o Operand) Resolve(v Values) (float64, bool) {
	if o.Key == "" {
		return o.Const, true
	}
	x, ok := v[o.Key]
	return x, ok
}

type Pair struct{ Left, Right float64 }

type Operator struct {
	Name      string
	NeedsPrev bool
	Holds     func(prev, cur Pair) bool
}

type OperandKind struct {
	Name  string
	Parse func(path string, raw json.RawMessage) (Operand, error)
}

var operandKinds = []OperandKind{
	{Name: "value", Parse: parseValue},
	{Name: "price", Parse: parsePrice},
	{Name: "indicator", Parse: parseIndicator},
	{Name: "field", Parse: parseField},
}

var operators = []Operator{
	{Name: "gt", Holds: func(_, c Pair) bool { return c.Left > c.Right }},
	{Name: "gte", Holds: func(_, c Pair) bool { return c.Left >= c.Right }},
	{Name: "lt", Holds: func(_, c Pair) bool { return c.Left < c.Right }},
	{Name: "lte", Holds: func(_, c Pair) bool { return c.Left <= c.Right }},
	{Name: "crosses_above", NeedsPrev: true, Holds: func(p, c Pair) bool {
		return p.Left <= p.Right && c.Left > c.Right
	}},
	{Name: "crosses_below", NeedsPrev: true, Holds: func(p, c Pair) bool {
		return p.Left >= p.Right && c.Left < c.Right
	}},
}

var intervals = []struct {
	Name string
	Mode Mode
}{
	{"1min", ModeStream},
	{"5min", ModeStream},
	{"1h", ModeStream},
	{"1day", ModeDaily},
}

var indicatorOutputs = map[string][]string{
	"macd":   {"macd", "macd_signal", "macd_hist"},
	"bbands": {"upper_band", "middle_band", "lower_band"},
}

func IndicatorOutput(params map[string]string) string {
	if output := params["output"]; output != "" {
		return output
	}
	if outputs, ok := indicatorOutputs[params["name"]]; ok {
		return outputs[0]
	}
	return params["name"]
}

const allowedIntervals = "1min, 5min, 1h (stream), 1day (daily)"

var (
	indicatorNameRe = regexp.MustCompile(`^[a-z0-9_]+$`)
	identifierRe    = regexp.MustCompile(`^[a-z_]+$`)
	reservedParams  = []string{"symbol", "apikey", "outputsize", "timezone", "format"}
)

func operandKindNames() string {
	names := make([]string, len(operandKinds))
	for i, k := range operandKinds {
		names[i] = k.Name
	}
	return strings.Join(names, ", ")
}

func operatorNames() string {
	names := make([]string, len(operators))
	for i, o := range operators {
		names[i] = o.Name
	}
	return strings.Join(names, ", ")
}

func parseValue(path string, raw json.RawMessage) (Operand, error) {
	var f float64
	if jsonType(raw) != "number" || json.Unmarshal(raw, &f) != nil {
		return Operand{}, invalid("%s.value: received %s; send a number, e.g. {\"value\": 1.085}", path, received(raw))
	}
	return Operand{Kind: "value", Const: f, Mode: ModeAny}, nil
}

func parsePrice(path string, raw json.RawMessage) (Operand, error) {
	fields, ok := object(raw)
	if !ok || len(fields) != 0 {
		return Operand{}, invalid("%s.price: received %s; send {} (price takes no parameters)", path, received(raw))
	}
	return Operand{Kind: "price", Key: "price", Mode: ModeAny, Source: "price", Label: "price"}, nil
}

func parseField(path string, raw json.RawMessage) (Operand, error) {
	p := path + ".field"
	text, ok := text(raw)
	segments := strings.Split(text, ".")
	valid := ok && len(segments) >= 2 && identifierRe.MatchString(segments[0])
	for _, s := range segments {
		valid = valid && s != ""
	}
	if !valid {
		return Operand{}, invalid("%s: received %s; send \"<endpoint>.<path>\", e.g. \"earnings.earnings.0.surprise_prc\" or \"statistics.valuations_metrics.trailing_pe\"", p, received(raw))
	}
	return Operand{
		Kind: "field", Key: "field:" + text, Mode: ModeDaily, Source: "field",
		Params: map[string]string{"path": text}, Label: "field " + text,
	}, nil
}

func parseIndicator(path string, raw json.RawMessage) (Operand, error) {
	p := path + ".indicator"
	fields, ok := object(raw)
	if !ok {
		return Operand{}, invalid("%s: received %s; send {\"name\": \"rsi\", \"interval\": \"5min\", \"time_period\": 14}", p, received(raw))
	}
	name, ok := text(fields["name"])
	if !ok || !indicatorNameRe.MatchString(name) {
		return Operand{}, invalid("%s.name: received %s; send a Twelve Data indicator name such as \"rsi\", \"sma\", \"ema\", \"macd\", \"bbands\", \"roc\"", p, received(fields["name"]))
	}
	interval, mode, err := parseInterval(p, fields["interval"])
	if err != nil {
		return Operand{}, err
	}
	params := map[string]string{"name": name, "interval": interval}
	pairs, err := parseParams(p, fields, params)
	if err != nil {
		return Operand{}, err
	}
	key := "indicator:" + name + "/" + interval
	if len(pairs) > 0 {
		key += "?" + strings.Join(pairs, "&")
	}
	return Operand{
		Kind: "indicator", Key: key, Mode: mode, Source: "indicator",
		Params: params, Label: "indicator " + name + " " + interval,
	}, nil
}

func parseInterval(path string, raw json.RawMessage) (string, Mode, error) {
	value, _ := text(raw)
	for _, i := range intervals {
		if i.Name == value {
			return value, i.Mode, nil
		}
	}
	what := "missing"
	if len(raw) > 0 {
		what = "unsupported interval " + received(raw)
	}
	return "", ModeAny, invalid("%s.interval: %s; allowed: %s", path, what, allowedIntervals)
}

func parseParams(path string, fields map[string]json.RawMessage, params map[string]string) ([]string, error) {
	keys := make([]string, 0, len(fields))
	for k := range fields {
		if k != "name" && k != "interval" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	pairs := make([]string, 0, len(keys))
	for _, k := range keys {
		for _, r := range reservedParams {
			if k == r {
				return nil, invalid("%s.%s: reserved; the engine sets symbol, apikey, outputsize, timezone and format", path, k)
			}
		}
		value, ok := paramValue(fields[k])
		if !ok || !identifierRe.MatchString(k) {
			return nil, invalid("%s.%s: received %s; indicator parameters are numbers, strings or booleans", path, k, received(fields[k]))
		}
		if err := checkOutput(path, params["name"], k, value); err != nil {
			return nil, err
		}
		params[k] = value
		pairs = append(pairs, k+"="+value)
	}
	return pairs, nil
}

func paramValue(raw json.RawMessage) (string, bool) {
	switch jsonType(raw) {
	case "string":
		return text(raw)
	case "boolean":
		return string(raw), true
	case "number":
		var f float64
		if json.Unmarshal(raw, &f) != nil {
			return "", false
		}
		return strconv.FormatFloat(f, 'f', -1, 64), true
	}
	return "", false
}

func checkOutput(path, indicator, key, value string) error {
	outputs, multi := indicatorOutputs[indicator]
	if key != "output" || !multi {
		return nil
	}
	for _, o := range outputs {
		if o == value {
			return nil
		}
	}
	return invalid("%s.output: unknown output %q for %s; allowed: %s (default %s)", path, value, indicator, strings.Join(outputs, ", "), outputs[0])
}
