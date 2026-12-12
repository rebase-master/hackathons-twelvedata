package service

import (
	"fmt"
	"testing"
)

func mustCondition(t *testing.T, condition string) Condition {
	t.Helper()
	rule, err := ParseRule([]byte(body(`["A"]`, condition)))
	if err != nil {
		t.Fatal(err)
	}
	return rule.Condition
}

func price(op string, value float64) string {
	return fmt.Sprintf(`{"left": {"price": {}}, "op": %q, "right": {"value": %v}}`, op, value)
}

func run(c Condition, series []Values) []bool {
	var state State
	fired := make([]bool, len(series))
	for i, v := range series {
		state, fired[i], _ = c.Evaluate(state, v)
	}
	return fired
}

func prices(xs ...float64) []Values {
	out := make([]Values, len(xs))
	for i, x := range xs {
		out[i] = Values{"price": x}
	}
	return out
}

func equalBools(a, b []bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestEvaluateOperators(t *testing.T) {
	tests := []struct {
		op     string
		series []float64
		want   []bool
	}{
		{"gt", []float64{1, 2, 3, 1, 2}, []bool{false, true, false, false, true}},
		{"gte", []float64{1, 2, 0, 3}, []bool{false, true, false, true}},
		{"lt", []float64{3, 1, 0, 3, 1}, []bool{false, true, false, false, true}},
		{"lte", []float64{3, 2, 3, 1}, []bool{false, false, false, true}},
		{"crosses_above", []float64{1, 2, 3, 1, 2}, []bool{false, true, false, false, true}},
		{"crosses_below", []float64{3, 1, 0, 3, 1}, []bool{false, true, false, false, true}},
	}
	for _, tt := range tests {
		t.Run(tt.op, func(t *testing.T) {
			c := mustCondition(t, price(tt.op, 1.5))
			if got := run(c, prices(tt.series...)); !equalBools(got, tt.want) {
				t.Fatalf("fired = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEvaluateCrossingBoundary(t *testing.T) {
	above := mustCondition(t, price("crosses_above", 2))
	if got := run(above, prices(2, 2.1)); !equalBools(got, []bool{false, true}) {
		t.Fatalf("touching then exceeding must cross: %v", got)
	}
	if got := run(above, prices(3, 2, 3)); !equalBools(got, []bool{false, false, true}) {
		t.Fatalf("a drop to equal then a rise must cross: %v", got)
	}
	below := mustCondition(t, price("crosses_below", 2))
	if got := run(below, prices(2, 1.9)); !equalBools(got, []bool{false, true}) {
		t.Fatalf("touching then dropping must cross: %v", got)
	}
}

func TestEvaluateFiresOncePerTruePeriod(t *testing.T) {
	c := mustCondition(t, price("gt", 1))
	got := run(c, prices(2, 3, 4, 0, 5, 6))
	want := []bool{true, false, false, false, true, false}
	if !equalBools(got, want) {
		t.Fatalf("fired = %v, want %v", got, want)
	}
}

func TestEvaluateUndefinedLeaf(t *testing.T) {
	c := mustCondition(t, `{"left": {"field": "statistics.pe"}, "op": "gt", "right": {"value": 10}}`)
	state, fired, used := c.Evaluate(State{}, Values{})
	if fired || state.True || len(state.Prev) != 0 || len(used) != 0 {
		t.Fatalf("undefined leaf must be false: %+v %v %v", state, fired, used)
	}
	_, fired, used = c.Evaluate(state, Values{"field:statistics.pe": 12})
	if !fired || used["field:statistics.pe"] != 12 {
		t.Fatalf("leaf must fire once data appears: %v %v", fired, used)
	}
}

func TestEvaluateCrossesNeedsPrevious(t *testing.T) {
	c := mustCondition(t, price("crosses_above", 1))
	state, fired, _ := c.Evaluate(State{}, Values{"price": 5})
	if fired || state.True {
		t.Fatal("crosses_above must be false without a previous value")
	}
	if _, ok := state.Prev["condition"]; !ok {
		t.Fatalf("previous pair must be recorded: %v", state.Prev)
	}
	_, fired, _ = c.Evaluate(State{Prev: map[string]Pair{"condition": {Left: 0, Right: 1}}}, Values{"price": 5})
	if !fired {
		t.Fatal("crosses_above must fire given a previous value below")
	}
}

func TestEvaluateCrossesAfterUndefinedGap(t *testing.T) {
	c := mustCondition(t, `{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "crosses_above", "right": {"value": 50}}`)
	key := "indicator:rsi/5min"
	state, _, _ := c.Evaluate(State{}, Values{key: 40})
	state, fired, _ := c.Evaluate(state, Values{})
	if fired {
		t.Fatal("undefined must not fire")
	}
	if _, fired, _ = c.Evaluate(state, Values{key: 60}); fired {
		t.Fatal("no previous pair after a gap, so no crossing")
	}
}

func TestEvaluateSeed(t *testing.T) {
	c := mustCondition(t, price("gt", 1))
	seeded := c.Seed(Values{"price": 5})
	if seeded.True {
		t.Fatal("seed must not be true")
	}
	if _, fired, _ := c.Evaluate(seeded, Values{"price": 6}); !fired {
		t.Fatal("seed has no memory of the truth, so the first true evaluation fires")
	}
	cross := mustCondition(t, price("crosses_above", 1))
	seeded = cross.Seed(Values{"price": 0})
	if _, fired, _ := cross.Evaluate(seeded, Values{"price": 2}); !fired {
		t.Fatal("seeded previous values must allow a crossing")
	}
}

func TestEvaluateNested(t *testing.T) {
	deep := mustCondition(t, `{"all": [
		{"any": [
			{"all": [`+price("gt", 10)+`, {"any": [`+price("lt", 100)+`, `+price("lt", 50)+`]}]},
			`+price("lt", -5)+`
		]},
		{"any": [`+price("gt", 0)+`, `+price("lt", 0)+`]}
	]}`)
	tests := []struct {
		price float64
		want  bool
	}{
		{20, true},
		{5, false},
		{-6, true},
		{100, false},
		{99, true},
	}
	for _, tt := range tests {
		state, _, _ := deep.Evaluate(State{}, Values{"price": tt.price})
		if state.True != tt.want {
			t.Errorf("price %v: true = %v, want %v", tt.price, state.True, tt.want)
		}
	}
}

func TestEvaluateTracksEveryLeaf(t *testing.T) {
	c := mustCondition(t, `{"all": [`+price("gt", 100)+`, `+price("crosses_above", 1)+`]}`)
	state, _, _ := c.Evaluate(State{}, Values{"price": 0.5})
	if len(state.Prev) != 2 {
		t.Fatalf("every leaf must record its pair even when an earlier leaf is false: %v", state.Prev)
	}
	_, fired, _ := c.Evaluate(state, Values{"price": 101})
	if !fired {
		t.Fatal("all leaves true with a crossing must fire")
	}
}

func TestEvaluateAnyKeepsFiringEdge(t *testing.T) {
	c := mustCondition(t, `{"any": [`+price("gt", 10)+`, `+price("lt", 0)+`]}`)
	got := run(c, prices(11, -1, 5, -2))
	want := []bool{true, false, false, true}
	if !equalBools(got, want) {
		t.Fatalf("fired = %v, want %v", got, want)
	}
}

func TestEvaluateUsedValues(t *testing.T) {
	c := mustCondition(t, `{"all": [`+price("gt", 1)+`, {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}]}`)
	_, fired, used := c.Evaluate(State{}, Values{"price": 2, "indicator:rsi/5min?time_period=14": 30})
	if !fired || len(used) != 2 || used["price"] != 2 || used["indicator:rsi/5min?time_period=14"] != 30 {
		t.Fatalf("fired=%v used=%v", fired, used)
	}
}
