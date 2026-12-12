package service

import (
	"fmt"
	"math"
)

var smaSpec = Spec{
	Name: "sma", Outputs: []string{"sma"},
	Params: []Param{period("time_period", "9", 2), seriesType()},
	New:    func(p map[string]string) Indicator { return newWindow(intParam(p, "time_period"), meanOf) },
}

var emaSpec = Spec{
	Name: "ema", Outputs: []string{"ema"},
	Params: []Param{period("time_period", "9", 2), seriesType()},
	New:    func(p map[string]string) Indicator { return newEMA(intParam(p, "time_period")) },
}

var rsiSpec = Spec{
	Name: "rsi", Outputs: []string{"rsi"},
	Params: []Param{period("time_period", "14", 2), seriesType()},
	New:    func(p map[string]string) Indicator { return &rsi{n: intParam(p, "time_period")} },
}

var macdSpec = Spec{
	Name: "macd", Outputs: []string{"macd", "macd_signal", "macd_hist"},
	Params: []Param{
		period("fast_period", "12", 2), period("slow_period", "26", 2),
		{Name: "signal_period", Default: "9", Check: integerBetween(1, 200)}, seriesType(),
	},
	Relation: func(p map[string]string) (string, string) {
		if intParam(p, "fast_period") >= intParam(p, "slow_period") {
			return "fast_period", fmt.Sprintf("received %s with slow_period %s; fast_period must be less than slow_period", p["fast_period"], p["slow_period"])
		}
		return "", ""
	},
	New: func(p map[string]string) Indicator {
		return newMACD(intParam(p, "fast_period"), intParam(p, "slow_period"), intParam(p, "signal_period"), p["output"])
	},
}

var bbandsSpec = Spec{
	Name: "bbands", Outputs: []string{"upper_band", "middle_band", "lower_band"},
	Params: []Param{
		period("time_period", "20", 2),
		{Name: "sd", Default: "2", Check: checkStdDev},
		{Name: "ma_type", Default: "SMA", Check: checkMAType},
		seriesType(),
	},
	New: func(p map[string]string) Indicator {
		sd := floatParam(p, "sd")
		return newWindow(intParam(p, "time_period"), bandOf(p["output"], sd))
	},
}

var rocSpec = Spec{
	Name: "roc", Outputs: []string{"roc"},
	Params: []Param{period("time_period", "9", 1), seriesType()},
	New:    func(p map[string]string) Indicator { return newROC(intParam(p, "time_period")) },
}

type window struct {
	values []float64
	next   int
	filled int
	sum    float64
	sumSq  float64
	result func(w *window) float64
}

func newWindow(n int, result func(w *window) float64) *window {
	return &window{values: make([]float64, n), result: result}
}

func (w *window) Update(x float64) {
	old := w.values[w.next]
	w.values[w.next] = x
	w.next = (w.next + 1) % len(w.values)
	w.sum += x - old
	w.sumSq += x*x - old*old
	if w.filled < len(w.values) {
		w.filled++
	}
}

func (w *window) Value() (float64, bool) {
	if w.filled < len(w.values) {
		return 0, false
	}
	return w.result(w), true
}

func (w *window) mean() float64 { return w.sum / float64(len(w.values)) }

func meanOf(w *window) float64 { return w.mean() }

func bandOf(output string, sd float64) func(w *window) float64 {
	return func(w *window) float64 {
		mid := w.mean()
		sigma := math.Sqrt(math.Max(w.sumSq/float64(len(w.values))-mid*mid, 0))
		switch output {
		case "upper_band":
			return mid + sd*sigma
		case "lower_band":
			return mid - sd*sigma
		}
		return mid
	}
}

type ema struct {
	n      int
	k      float64
	seed   float64
	seen   int
	value  float64
	seeded bool
}

func newEMA(n int) *ema { return &ema{n: n, k: 2 / float64(n+1)} }

func (e *ema) Update(x float64) {
	if e.seeded {
		e.value += e.k * (x - e.value)
		return
	}
	e.seed += x
	e.seen++
	if e.seen == e.n {
		e.value = e.seed / float64(e.n)
		e.seeded = true
	}
}

func (e *ema) Value() (float64, bool) { return e.value, e.seeded }

func (e *ema) startAt(seed float64) {
	e.value = seed
	e.seeded = true
}

type rsi struct {
	n        int
	last     float64
	count    int
	gain     float64
	loss     float64
	defined  bool
	hasPrior bool
}

func (r *rsi) Update(x float64) {
	if !r.hasPrior {
		r.last = x
		r.hasPrior = true
		return
	}
	d := x - r.last
	r.last = x
	g, l := math.Max(d, 0), math.Max(-d, 0)
	n := float64(r.n)
	switch {
	case r.defined:
		r.gain = (r.gain*(n-1) + g) / n
		r.loss = (r.loss*(n-1) + l) / n
	default:
		r.gain += g
		r.loss += l
		r.count++
		if r.count == r.n {
			r.gain /= n
			r.loss /= n
			r.defined = true
		}
	}
}

func (r *rsi) Value() (float64, bool) {
	if !r.defined {
		return 0, false
	}
	if r.gain+r.loss == 0 {
		return 0, true
	}
	return 100 * r.gain / (r.gain + r.loss), true
}

type macd struct {
	fast, slow, signal int
	output             string
	head               []float64
	fastEMA, slowEMA   *ema
	signalEMA          *ema
	line               float64
	hist               float64
	defined            bool
}

func newMACD(fast, slow, signal int, output string) *macd {
	return &macd{fast: fast, slow: slow, signal: signal, output: output,
		fastEMA: newEMA(fast), slowEMA: newEMA(slow), signalEMA: newEMA(signal)}
}

func (m *macd) Update(x float64) {
	if !m.slowEMA.seeded {
		m.head = append(m.head, x)
		if len(m.head) < m.slow {
			return
		}
		m.slowEMA.startAt(mean(m.head))
		m.fastEMA.startAt(mean(m.head[m.slow-m.fast:]))
		m.head = nil
	} else {
		m.slowEMA.Update(x)
		m.fastEMA.Update(x)
	}
	m.line = m.fastEMA.value - m.slowEMA.value
	m.signalEMA.Update(m.line)
	if signal, ok := m.signalEMA.Value(); ok {
		m.hist = m.line - signal
		m.defined = true
	}
}

func (m *macd) Value() (float64, bool) {
	if !m.defined {
		return 0, false
	}
	switch m.output {
	case "macd_signal":
		return m.line - m.hist, true
	case "macd_hist":
		return m.hist, true
	}
	return m.line, true
}

func mean(xs []float64) float64 {
	sum := 0.0
	for _, x := range xs {
		sum += x
	}
	return sum / float64(len(xs))
}

type roc struct {
	values []float64
	next   int
	filled int
}

func newROC(n int) *roc { return &roc{values: make([]float64, n+1)} }

func (r *roc) Update(x float64) {
	r.values[r.next] = x
	r.next = (r.next + 1) % len(r.values)
	if r.filled < len(r.values) {
		r.filled++
	}
}

func (r *roc) Value() (float64, bool) {
	if r.filled < len(r.values) {
		return 0, false
	}
	base := r.values[r.next]
	latest := r.values[(r.next+len(r.values)-1)%len(r.values)]
	if base == 0 {
		return 0, true
	}
	return 100 * (latest - base) / base, true
}
