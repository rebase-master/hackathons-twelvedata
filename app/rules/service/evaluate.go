package service

type Values map[string]float64

type State struct {
	True bool
	Prev map[string]Pair
}

type evaluation struct {
	prev map[string]Pair
	cur  map[string]Pair
	vals Values
	used Values
}

func (c Condition) Evaluate(prev State, v Values) (State, bool, Values) {
	e := evaluation{prev: prev.Prev, cur: map[string]Pair{}, vals: v, used: Values{}}
	result := e.node(c)
	return State{True: result, Prev: e.cur}, result && !prev.True, e.used
}

func (c Condition) Seed(v Values) State {
	state, _, _ := c.Evaluate(State{}, v)
	state.True = false
	return state
}

func (e *evaluation) node(c Condition) bool {
	switch {
	case len(c.All) > 0:
		result := true
		for _, child := range c.All {
			result = e.node(child) && result
		}
		return result
	case len(c.Any) > 0:
		result := false
		for _, child := range c.Any {
			result = e.node(child) || result
		}
		return result
	}
	return e.leaf(c)
}

func (e *evaluation) leaf(c Condition) bool {
	left, leftOK := e.resolve(*c.Left)
	right, rightOK := e.resolve(*c.Right)
	if !leftOK || !rightOK {
		return false
	}
	cur := Pair{Left: left, Right: right}
	e.cur[c.Path] = cur
	before, seen := e.prev[c.Path]
	if c.Op.NeedsPrev && !seen {
		return false
	}
	return c.Op.Holds(before, cur)
}

func (e *evaluation) resolve(o Operand) (float64, bool) {
	x, ok := o.Resolve(e.vals)
	if ok && o.Key != "" {
		e.used[o.Key] = x
	}
	return x, ok
}
