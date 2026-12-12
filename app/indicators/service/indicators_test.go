package service

import (
	"math"
	"testing"
)

func build(t *testing.T, name string, given map[string]string) Indicator {
	t.Helper()
	spec, ok := Lookup(name)
	if !ok {
		t.Fatalf("no spec %s", name)
	}
	return spec.New(spec.Filled(given))
}

func series(ind Indicator, xs ...float64) (values []float64, firstDefined int) {
	for i, x := range xs {
		ind.Update(x)
		if v, ok := ind.Value(); ok {
			if firstDefined == 0 {
				firstDefined = i + 1
			}
			values = append(values, v)
		}
	}
	return values, firstDefined
}

func expect(t *testing.T, name string, got []float64, first, wantFirst int, want ...float64) {
	t.Helper()
	if first != wantFirst || len(got) != len(want) {
		t.Fatalf("%s: first defined at %d (want %d), %d values (want %d)", name, first, wantFirst, len(got), len(want))
	}
	for i := range want {
		if math.Abs(got[i]-want[i]) > 1e-9 {
			t.Fatalf("%s: value %d = %v, want %v", name, i, got[i], want[i])
		}
	}
}

func TestSMA(t *testing.T) {
	got, first := series(build(t, "sma", map[string]string{"time_period": "3"}), 1, 2, 3, 4, 5)
	expect(t, "sma", got, first, 3, 2, 3, 4)
}

func TestEMASeedsWithTheMeanThenSmooths(t *testing.T) {
	got, first := series(build(t, "ema", map[string]string{"time_period": "3"}), 1, 2, 3, 4)
	expect(t, "ema", got, first, 3, 2, 3)
}

func TestRSIUsesWilderSmoothingAndNeedsPeriodPlusOneCandles(t *testing.T) {
	got, first := series(build(t, "rsi", map[string]string{"time_period": "2"}), 1, 2, 3, 2)
	expect(t, "rsi", got, first, 3, 100, 50)
}

func TestRSIOfAFlatSeriesIsZero(t *testing.T) {
	got, first := series(build(t, "rsi", map[string]string{"time_period": "2"}), 5, 5, 5, 5)
	expect(t, "rsi flat", got, first, 3, 0, 0)
}

func TestROC(t *testing.T) {
	got, first := series(build(t, "roc", map[string]string{"time_period": "2"}), 10, 11, 12, 15)
	expect(t, "roc", got, first, 3, 20, 100*4.0/11)
}

func TestROCWithAZeroBaseIsZero(t *testing.T) {
	got, first := series(build(t, "roc", map[string]string{"time_period": "1"}), 0, 5)
	expect(t, "roc zero", got, first, 2, 0)
}

func TestBBandsUsePopulationDeviation(t *testing.T) {
	for output, want := range map[string]float64{"upper_band": 4, "middle_band": 2, "lower_band": 0} {
		got, first := series(build(t, "bbands", map[string]string{"time_period": "2", "output": output}), 1, 3)
		expect(t, output, got, first, 2, want)
	}
}

func TestBBandsRadicandNeverGoesNegative(t *testing.T) {
	got, _ := series(build(t, "bbands", map[string]string{"time_period": "2", "output": "upper_band"}), 0.1, 0.1)
	if math.IsNaN(got[0]) || math.Abs(got[0]-0.1) > 1e-6 {
		t.Fatalf("flat window upper band = %v", got[0])
	}
}

func TestMACDAlignsBothEMAsToTheSlowSeed(t *testing.T) {
	params := map[string]string{"fast_period": "2", "slow_period": "3", "signal_period": "2"}
	xs := []float64{1, 2, 3, 4, 7}
	for output, want := range map[string][]float64{
		"macd":        {0.5, 5.8333333333333333 - 5},
		"macd_signal": {0.5, 0.5 + 2.0/3*(5.8333333333333333-5-0.5)},
		"macd_hist":   {0, 0.1111111111111111},
	} {
		given := map[string]string{"output": output}
		for k, v := range params {
			given[k] = v
		}
		got, first := series(build(t, "macd", given), xs...)
		expect(t, output, got, first, 4, want...)
	}
}

func TestEveryIndicatorIsUndefinedUntilItsWarmUpCount(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]string
		first  int
	}{
		{"sma", map[string]string{"time_period": "5"}, 5},
		{"ema", map[string]string{"time_period": "5"}, 5},
		{"rsi", map[string]string{"time_period": "5"}, 6},
		{"roc", map[string]string{"time_period": "5"}, 6},
		{"bbands", map[string]string{"time_period": "5"}, 5},
		{"macd", map[string]string{"fast_period": "3", "slow_period": "5", "signal_period": "4"}, 8},
	}
	xs := make([]float64, 30)
	for i := range xs {
		xs[i] = float64(i%7) + 1
	}
	for _, tc := range tests {
		if _, first := series(build(t, tc.name, tc.params), xs...); first != tc.first {
			t.Errorf("%s first defined at %d, want %d", tc.name, first, tc.first)
		}
	}
}

func TestSpecsAreConsistent(t *testing.T) {
	for _, spec := range Specs {
		filled := spec.Filled(nil)
		for _, p := range spec.Params {
			if err := p.Check(p.Default); err != nil {
				t.Errorf("%s.%s default %q rejected: %v", spec.Name, p.Name, p.Default, err)
			}
		}
		if filled["output"] != spec.Outputs[0] {
			t.Errorf("%s default output %q", spec.Name, filled["output"])
		}
		if spec.Relation != nil {
			if param, reason := spec.Relation(filled); param != "" {
				t.Errorf("%s defaults violate a relation: %s %s", spec.Name, param, reason)
			}
		}
	}
}

func TestParamChecks(t *testing.T) {
	tests := []struct{ indicator, param, value, ok string }{
		{"sma", "time_period", "0", "send an integer from 2 to 200"},
		{"sma", "time_period", "201", "send an integer from 2 to 200"},
		{"sma", "time_period", "1.5", "send an integer from 2 to 200"},
		{"roc", "time_period", "1", ""},
		{"macd", "signal_period", "1", ""},
		{"sma", "series_type", "hl2", "allowed: open, high, low, close"},
		{"bbands", "ma_type", "EMA", "only SMA is supported on stream intervals"},
		{"bbands", "ma_type", "sma", ""},
		{"bbands", "sd", "-1", "send a number greater than 0 and at most 10"},
		{"bbands", "sd", "10.5", "send a number greater than 0 and at most 10"},
		{"bbands", "sd", "2.5", ""},
	}
	for _, tc := range tests {
		spec, _ := Lookup(tc.indicator)
		p, ok := spec.Param(tc.param)
		if !ok {
			t.Fatalf("%s has no %s", tc.indicator, tc.param)
		}
		got := ""
		if err := p.Check(tc.value); err != nil {
			got = err.Error()
		}
		if got != tc.ok {
			t.Errorf("%s.%s=%s: %q, want %q", tc.indicator, tc.param, tc.value, got, tc.ok)
		}
	}
}

func TestMACDRelationAndSource(t *testing.T) {
	spec, _ := Lookup("macd")
	if param, reason := spec.Relation(map[string]string{"fast_period": "26", "slow_period": "12"}); param != "fast_period" || reason == "" {
		t.Fatalf("relation = %q %q", param, reason)
	}
	bar := Bar{Open: 1, High: 4, Low: 0.5, Close: 2}
	for seriesType, want := range map[string]float64{"open": 1, "high": 4, "low": 0.5, "close": 2} {
		if got := Source(bar, seriesType); got != want {
			t.Errorf("%s = %v", seriesType, got)
		}
	}
}
