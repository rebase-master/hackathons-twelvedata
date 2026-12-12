package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxNesting     = 16
	maxComparisons = 100
	maxSymbols     = 100
	maxSymbolLen   = 32
	maxNameLen     = 200
	evalPrefix     = "EVAL:"

	bodyHint = `send an object {"name": string, "symbols": [string], "condition": object}`
	nodeHint = `send a comparison {"left", "op", "right"} or a group {"all": [...]} / {"any": [...]}`
)

type InvalidError struct{ Reason string }

func (e *InvalidError) Error() string { return e.Reason }

func invalid(format string, args ...any) *InvalidError {
	return &InvalidError{Reason: fmt.Sprintf(format, args...)}
}

type Condition struct {
	Path  string
	All   []Condition
	Any   []Condition
	Left  *Operand
	Op    *Operator
	Right *Operand
}

type Rule struct {
	RuleID    string
	UserID    string
	Name      string
	Symbols   []string
	Condition Condition
	Raw       json.RawMessage
	Mode      Mode
	CreatedAt time.Time
}

func ParseRule(body []byte) (Rule, error) {
	fields, err := parseBody(body)
	if err != nil {
		return Rule{}, err
	}
	name, err := parseName(fields["name"])
	if err != nil {
		return Rule{}, err
	}
	symbols, err := parseSymbols(fields["symbols"])
	if err != nil {
		return Rule{}, err
	}
	cond, raw, err := parseCondition(fields["condition"])
	if err != nil {
		return Rule{}, err
	}
	mode, err := classify(cond, symbols)
	if err != nil {
		return Rule{}, err
	}
	return Rule{Name: name, Symbols: symbols, Condition: cond, Raw: raw, Mode: mode}, nil
}

func parseBody(body []byte) (map[string]json.RawMessage, error) {
	var raw json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, invalid("body: invalid JSON: %v; %s", err, bodyHint)
	}
	fields, ok := object(raw)
	if !ok {
		return nil, invalid("body: received %s; %s", jsonType(raw), bodyHint)
	}
	return fields, nil
}

func parseName(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	name, ok := text(raw)
	if !ok {
		return "", invalid("name: received %s; send a string of at most %d characters", jsonType(raw), maxNameLen)
	}
	if n := utf8.RuneCountInString(name); n > maxNameLen {
		return "", invalid("name: received %d characters; send a string of at most %d characters", n, maxNameLen)
	}
	return name, nil
}

func parseSymbols(raw json.RawMessage) ([]string, error) {
	const example = `e.g. ["EUR/USD"]`
	var items []json.RawMessage
	if len(raw) > 0 && jsonType(raw) != "array" {
		return nil, invalid("symbols: received %s; send 1 to %d symbols, %s", received(raw), maxSymbols, example)
	}
	if len(raw) == 0 || json.Unmarshal(raw, &items) != nil || len(items) == 0 {
		return nil, invalid("symbols: missing or empty; send 1 to %d symbols, %s", maxSymbols, example)
	}
	if len(items) > maxSymbols {
		return nil, invalid("symbols: received %d symbols; send at most %d", len(items), maxSymbols)
	}
	symbols := make([]string, 0, len(items))
	seen := map[string]int{}
	for i, item := range items {
		s, ok := text(item)
		if !ok || s == "" || utf8.RuneCountInString(s) > maxSymbolLen {
			return nil, invalid("symbols[%d]: received %s; send a symbol string such as \"AAPL\", \"BTC/USD\" or \"EVAL:A\"", i, received(item))
		}
		if first, dup := seen[s]; dup {
			return nil, invalid("symbols[%d]: %q is already listed at symbols[%d]; list each symbol once", i, s, first)
		}
		seen[s] = i
		symbols = append(symbols, s)
	}
	return symbols, nil
}

func parseCondition(raw json.RawMessage) (Condition, json.RawMessage, error) {
	if len(raw) == 0 {
		return Condition{}, nil, invalid("condition: missing; %s", nodeHint)
	}
	p := &parser{}
	cond, err := p.node("condition", raw, 0)
	if err != nil {
		return Condition{}, nil, err
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return Condition{}, nil, invalid("condition: invalid JSON: %v", err)
	}
	return cond, compact.Bytes(), nil
}

type parser struct{ comparisons int }

func (p *parser) node(path string, raw json.RawMessage, depth int) (Condition, error) {
	fields, ok := object(raw)
	if !ok {
		return Condition{}, invalid("%s: received %s; %s", path, jsonType(raw), nodeHint)
	}
	_, hasAll := fields["all"]
	_, hasAny := fields["any"]
	group := hasAll || hasAny
	comparison := hasKey(fields, "left", "op", "right")
	if group == comparison || (hasAll && hasAny) {
		return Condition{}, invalid("%s: has keys %s; a node is either {\"left\",\"op\",\"right\"} or {\"all\": [...]} or {\"any\": [...]}", path, keyList(fields))
	}
	if group {
		return p.group(path, fields, hasAll, depth+1)
	}
	return p.comparison(path, fields)
}

func (p *parser) group(path string, fields map[string]json.RawMessage, isAll bool, depth int) (Condition, error) {
	if depth > maxNesting {
		return Condition{}, invalid("condition: more than %d levels of nesting", maxNesting)
	}
	key := "any"
	if isAll {
		key = "all"
	}
	var items []json.RawMessage
	if json.Unmarshal(fields[key], &items) != nil || len(items) == 0 {
		return Condition{}, invalid("%s.%s: received %s; send a non-empty array of conditions", path, key, received(fields[key]))
	}
	children := make([]Condition, len(items))
	for i, item := range items {
		child, err := p.node(fmt.Sprintf("%s.%s[%d]", path, key, i), item, depth)
		if err != nil {
			return Condition{}, err
		}
		children[i] = child
	}
	if isAll {
		return Condition{Path: path, All: children}, nil
	}
	return Condition{Path: path, Any: children}, nil
}

func (p *parser) comparison(path string, fields map[string]json.RawMessage) (Condition, error) {
	p.comparisons++
	if p.comparisons > maxComparisons {
		return Condition{}, invalid("condition: more than %d comparisons", maxComparisons)
	}
	left, err := parseOperand(path+".left", fields["left"])
	if err != nil {
		return Condition{}, err
	}
	op, err := parseOperator(path+".op", fields["op"])
	if err != nil {
		return Condition{}, err
	}
	right, err := parseOperand(path+".right", fields["right"])
	if err != nil {
		return Condition{}, err
	}
	return Condition{Path: path, Left: &left, Op: &op, Right: &right}, nil
}

func parseOperator(path string, raw json.RawMessage) (Operator, error) {
	name, _ := text(raw)
	for _, o := range operators {
		if o.Name == name {
			return o, nil
		}
	}
	what := "missing"
	if len(raw) > 0 {
		what = "unknown operator " + received(raw)
	}
	return Operator{}, invalid("%s: %s; allowed: %s", path, what, operatorNames())
}

func parseOperand(path string, raw json.RawMessage) (Operand, error) {
	if len(raw) == 0 {
		return Operand{}, invalid("%s: missing; send an operand: {\"value\": number}, {\"price\": {}}, {\"indicator\": {\"name\", \"interval\", ...}} or {\"field\": \"endpoint.path\"}", path)
	}
	fields, ok := object(raw)
	if !ok || len(fields) != 1 {
		return Operand{}, invalid("%s: received %s; an operand has exactly one key: %s", path, operandShape(raw, fields), operandKindNames())
	}
	for name, inner := range fields {
		for _, kind := range operandKinds {
			if kind.Name == name {
				return kind.Parse(path, inner)
			}
		}
		return Operand{}, invalid("%s: unknown operand %q; allowed: %s", path, name, operandKindNames())
	}
	return Operand{}, nil
}

func operandShape(raw json.RawMessage, fields map[string]json.RawMessage) string {
	if fields == nil {
		return jsonType(raw)
	}
	return "keys " + keyList(fields)
}

func (c Condition) Leaves() []Condition {
	if len(c.All) == 0 && len(c.Any) == 0 {
		return []Condition{c}
	}
	var leaves []Condition
	for _, child := range append(append([]Condition{}, c.All...), c.Any...) {
		leaves = append(leaves, child.Leaves()...)
	}
	return leaves
}

type located struct {
	path    string
	operand Operand
}

func (c Condition) operands() []located {
	var out []located
	for _, leaf := range c.Leaves() {
		out = append(out,
			located{leaf.Path + ".left", *leaf.Left},
			located{leaf.Path + ".right", *leaf.Right})
	}
	return out
}

func classify(c Condition, symbols []string) (Mode, error) {
	var daily, stream *located
	for _, o := range c.operands() {
		o := o
		switch {
		case o.operand.Mode == ModeDaily && daily == nil:
			daily = &o
		case o.operand.Mode == ModeStream && stream == nil:
			stream = &o
		}
	}
	if daily != nil && stream != nil {
		return 0, invalid("condition: mixes daily operands (%s: %s) with stream operands (%s: %s); a rule is evaluated either on daily candles or on ticks: use interval 1day for every indicator, or remove 1day indicators and fields",
			daily.path, daily.operand.Label, stream.path, stream.operand.Label)
	}
	if daily == nil {
		return ModeStream, nil
	}
	for i, s := range symbols {
		if strings.HasPrefix(s, evalPrefix) {
			return 0, invalid("symbols[%d]: %q receives only /eval/ticks ticks, but %s (%s) needs daily data; use a market symbol or only price, value and stream indicators",
				i, s, daily.path, daily.operand.Label)
		}
	}
	return ModeDaily, nil
}

func (c Condition) StreamIndicatorError() error {
	for _, o := range c.operands() {
		if o.operand.Mode == ModeStream {
			return invalid("%s: %s is a stream interval; backtest evaluates daily candles only, so use interval 1day", o.path, o.operand.Label)
		}
	}
	return nil
}

func object(raw json.RawMessage) (map[string]json.RawMessage, bool) {
	if jsonType(raw) != "object" {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return nil, false
	}
	return fields, true
}

func text(raw json.RawMessage) (string, bool) {
	var s string
	if jsonType(raw) != "string" || json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

func jsonType(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "missing"
	}
	switch trimmed[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case '"':
		return "string"
	case 't', 'f':
		return "boolean"
	case 'n':
		return "null"
	}
	return "number"
}

func received(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "missing"
	}
	var compact bytes.Buffer
	if json.Compact(&compact, raw) != nil {
		return "an invalid value"
	}
	s := compact.String()
	if len(s) > 60 {
		s = s[:60] + "..."
	}
	if jsonType(raw) == "string" {
		s += " (string)"
	}
	return s
}

func hasKey(fields map[string]json.RawMessage, keys ...string) bool {
	for _, k := range keys {
		if _, ok := fields[k]; ok {
			return true
		}
	}
	return false
}

func keyList(fields map[string]json.RawMessage) string {
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out, _ := json.Marshal(keys)
	return string(out)
}
