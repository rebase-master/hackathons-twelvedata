package service

import (
	"time"

	indicators "github.com/rebase-master/hackathons-twelvedata/app/indicators/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
)

const maxClosedCandles = 2000

type Candle = repository.Candle

type frame struct {
	Name string
	Span time.Duration
}

var frames = []frame{{"1min", time.Minute}, {"5min", 5 * time.Minute}, {"1h", time.Hour}}

type closedCandle struct {
	Interval frame
	Candle   Candle
}

type tracked struct {
	interval   string
	seriesType string
	ind        indicators.Indicator
}

type book struct {
	open    map[string]Candle
	tracked map[string]*tracked
}

func newBook() *book {
	return &book{open: map[string]Candle{}, tracked: map[string]*tracked{}}
}

func (b *book) add(price float64, bucket time.Time, live bool) ([]closedCandle, []frame) {
	var closed []closedCandle
	var late []frame
	for _, f := range frames {
		start := bucket.UTC().Truncate(f.Span)
		current, ok := b.open[f.Name]
		switch {
		case !ok:
			b.open[f.Name] = Candle{Start: start, Open: price, High: price, Low: price, Close: price}
		case start.After(current.Start):
			closed = append(closed, closedCandle{Interval: f, Candle: current})
			b.open[f.Name] = Candle{Start: start, Open: price, High: price, Low: price, Close: price}
		case live && start.Before(current.Start):
			late = append(late, f)
		default:
			current.High = max(current.High, price)
			current.Low = min(current.Low, price)
			current.Close = price
			b.open[f.Name] = current
		}
	}
	return closed, late
}

func (b *book) forget(interval string) {
	for key, t := range b.tracked {
		if t.interval == interval {
			delete(b.tracked, key)
		}
	}
}

func (b *book) feed(closed []closedCandle) {
	for _, c := range closed {
		for _, t := range b.tracked {
			if t.interval == c.Interval.Name {
				t.feed(c.Candle)
			}
		}
	}
}

func (b *book) values(operands []rules.Operand, warm func(interval string) bool) rules.Values {
	values := rules.Values{}
	for _, op := range operands {
		t, ok := b.tracked[op.Key]
		if !ok || !warm(t.interval) {
			continue
		}
		if v, defined := t.ind.Value(); defined {
			values[op.Key] = v
		}
	}
	return values
}

func newTracked(op rules.Operand) (*tracked, bool) {
	spec, ok := indicators.Lookup(op.Params["name"])
	if !ok {
		return nil, false
	}
	filled := spec.Filled(op.Params)
	return &tracked{interval: op.Params["interval"], seriesType: filled["series_type"], ind: spec.New(filled)}, true
}

func (t *tracked) feed(c Candle) {
	bar := indicators.Bar{Open: c.Open, High: c.High, Low: c.Low, Close: c.Close}
	t.ind.Update(indicators.Source(bar, t.seriesType))
}

func (t *tracked) replay(candles []Candle) {
	for _, c := range candles {
		t.feed(c)
	}
}

func streamIndicators(rs []rules.Rule) []rules.Operand {
	var operands []rules.Operand
	seen := map[string]bool{}
	for _, rule := range rs {
		for _, leaf := range rule.Condition.Leaves() {
			for _, op := range []*rules.Operand{leaf.Left, leaf.Right} {
				if op.Kind == "indicator" && op.Mode == rules.ModeStream && !seen[op.Key] {
					seen[op.Key] = true
					operands = append(operands, *op)
				}
			}
		}
	}
	return operands
}
