package service

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

type Bar struct{ Open, High, Low, Close float64 }

type Indicator interface {
	Update(x float64)
	Value() (float64, bool)
}

type Param struct {
	Name    string
	Default string
	Check   func(value string) error
}

type Spec struct {
	Name     string
	Params   []Param
	Outputs  []string
	Relation func(p map[string]string) (param, detail string)
	New      func(p map[string]string) Indicator
}

var seriesTypes = []string{"open", "high", "low", "close"}

var Specs = []Spec{smaSpec, emaSpec, rsiSpec, macdSpec, bbandsSpec, rocSpec}

func Lookup(name string) (Spec, bool) {
	for _, spec := range Specs {
		if spec.Name == name {
			return spec, true
		}
	}
	return Spec{}, false
}

func Names() string {
	names := make([]string, len(Specs))
	for i, spec := range Specs {
		names[i] = spec.Name
	}
	return strings.Join(names, ", ")
}

func (s Spec) Param(name string) (Param, bool) {
	for _, p := range s.Params {
		if p.Name == name {
			return p, true
		}
	}
	return Param{}, false
}

func (s Spec) ParamNames() string {
	names := make([]string, 0, len(s.Params)+1)
	for _, p := range s.Params {
		names = append(names, p.Name)
	}
	return strings.Join(append(names, "output"), ", ")
}

func (s Spec) Filled(given map[string]string) map[string]string {
	filled := make(map[string]string, len(s.Params)+1)
	for _, p := range s.Params {
		filled[p.Name] = p.Default
	}
	filled["output"] = s.Outputs[0]
	for k, v := range given {
		filled[k] = v
	}
	return filled
}

func Source(b Bar, seriesType string) float64 {
	switch seriesType {
	case "open":
		return b.Open
	case "high":
		return b.High
	case "low":
		return b.Low
	}
	return b.Close
}

func integerBetween(low, high int) func(string) error {
	return func(value string) error {
		n, err := strconv.Atoi(value)
		if err != nil || n < low || n > high {
			return fmt.Errorf("send an integer from %d to %d", low, high)
		}
		return nil
	}
}

func checkSeriesType(value string) error {
	for _, t := range seriesTypes {
		if t == value {
			return nil
		}
	}
	return fmt.Errorf("allowed: %s", strings.Join(seriesTypes, ", "))
}

func checkStdDev(value string) error {
	f, err := strconv.ParseFloat(value, 64)
	if err != nil || f <= 0 || f > 10 {
		return errors.New("send a number greater than 0 and at most 10")
	}
	return nil
}

func checkMAType(value string) error {
	if !strings.EqualFold(value, "SMA") {
		return errors.New("only SMA is supported on stream intervals")
	}
	return nil
}

func period(name, def string, low int) Param {
	return Param{Name: name, Default: def, Check: integerBetween(low, 200)}
}

func seriesType() Param { return Param{Name: "series_type", Default: "close", Check: checkSeriesType} }

func intParam(p map[string]string, name string) int {
	n, _ := strconv.Atoi(p[name])
	return n
}

func floatParam(p map[string]string, name string) float64 {
	f, _ := strconv.ParseFloat(p[name], 64)
	return f
}
