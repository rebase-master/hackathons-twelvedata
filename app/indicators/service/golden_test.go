package service

import (
	"encoding/json"
	"math"
	"os"
	"strconv"
	"testing"
)

func loadRows(t *testing.T, name string) (map[string]map[string]float64, []string) {
	t.Helper()
	raw, err := os.ReadFile("testdata/btcusd_5min/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Values []map[string]string `json:"values"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	rows := map[string]map[string]float64{}
	var order []string
	for i := len(body.Values) - 1; i >= 0; i-- {
		row := map[string]float64{}
		for k, v := range body.Values[i] {
			if f, err := strconv.ParseFloat(v, 64); err == nil && k != "datetime" {
				row[k] = f
			}
		}
		date := body.Values[i]["datetime"]
		rows[date] = row
		order = append(order, date)
	}
	return rows, order
}

func TestGoldenAgainstAPIValues(t *testing.T) {
	prices, order := loadRows(t, "time_series")
	tests := []struct {
		file, name, output string
		params             map[string]string
		relative           float64
		absoluteOfClose    float64
	}{
		{"sma", "sma", "sma", map[string]string{"time_period": "20"}, 1e-6, 0},
		{"ema", "ema", "ema", map[string]string{"time_period": "20"}, 1e-3, 0},
		{"rsi", "rsi", "rsi", nil, 1e-3, 0},
		{"macd", "macd", "macd", nil, 0, 1e-4},
		{"macd", "macd", "macd_signal", nil, 0, 1e-4},
		{"macd", "macd", "macd_hist", nil, 0, 1e-4},
		{"bbands", "bbands", "upper_band", nil, 1e-6, 0},
		{"bbands", "bbands", "middle_band", nil, 1e-6, 0},
		{"bbands", "bbands", "lower_band", nil, 1e-6, 0},
		{"roc", "roc", "roc", nil, 1e-6, 0},
	}
	for _, tc := range tests {
		expected, _ := loadRows(t, tc.file)
		given := map[string]string{"output": tc.output}
		for k, v := range tc.params {
			given[k] = v
		}
		ind := build(t, tc.name, given)
		worst, worstAbs, compared := 0.0, 0.0, 0
		for i, date := range order {
			ind.Update(prices[date]["close"])
			want, listed := expected[date][tc.output]
			got, defined := ind.Value()
			if i < 400 || !listed {
				continue
			}
			if !defined {
				t.Fatalf("%s %s: undefined at bar %d", tc.file, tc.output, i)
			}
			diff := math.Abs(got - want)
			scale := math.Abs(want)
			if tc.absoluteOfClose > 0 {
				scale = prices[date]["close"]
				if diff/scale > tc.absoluteOfClose {
					t.Fatalf("%s %s %s: got %v want %v", tc.file, tc.output, date, got, want)
				}
			} else if diff/scale > tc.relative && diff > 1e-5 {
				t.Fatalf("%s %s %s: got %v want %v", tc.file, tc.output, date, got, want)
			}
			worst = math.Max(worst, diff/math.Max(math.Abs(want), 1e-12))
			worstAbs = math.Max(worstAbs, diff)
			compared++
		}
		if compared < 500 {
			t.Fatalf("%s %s: only %d values compared", tc.file, tc.output, compared)
		}
		t.Logf("%s %s: %d values, worst relative difference %.2e, worst absolute %.2e", tc.file, tc.output, compared, worst, worstAbs)
	}
}
