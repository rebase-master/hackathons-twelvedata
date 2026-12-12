package service

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"

	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

const commonStock = "Common Stock"

var reportEndpoints = map[string]bool{
	"earnings":         true,
	"income_statement": true,
	"balance_sheet":    true,
	"cash_flow":        true,
}

func fieldSource(ctx context.Context, client *marketdata.Client, symbol string, op rules.Operand) (Lookup, error) {
	segments := strings.Split(op.Params["path"], ".")
	endpoint, path := segments[0], segments[1:]
	value, ok, err := fieldValue(ctx, client, symbol, endpoint, path)
	if err != nil {
		return nil, err
	}
	return func(string) (float64, bool) { return value, ok }, nil
}

func fieldValue(ctx context.Context, client *marketdata.Client, symbol, endpoint string, path []string) (float64, bool, error) {
	if reportEndpoints[endpoint] {
		candles, err := client.Series(ctx, "time_series", symbol, dailyParams())
		if err != nil && !errors.Is(err, marketdata.ErrNoData) {
			return 0, false, err
		}
		if !strings.EqualFold(strings.TrimSpace(candles.Type), commonStock) {
			return 0, false, nil
		}
	}
	doc, err := client.Document(ctx, endpoint, symbol)
	if errors.Is(err, marketdata.ErrNoData) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if value, ok := walk(doc, path); ok {
		return value, true, nil
	}
	if body, isObject := doc.(map[string]any); isObject {
		value, ok := walk(body[endpoint], path)
		return value, ok, nil
	}
	return 0, false, nil
}

func walk(node any, path []string) (float64, bool) {
	for _, segment := range path {
		switch n := node.(type) {
		case map[string]any:
			child, ok := n[segment]
			if !ok {
				return 0, false
			}
			node = child
		case []any:
			index, err := strconv.Atoi(segment)
			if err != nil || index < 0 || index >= len(n) {
				return 0, false
			}
			node = n[index]
		default:
			return 0, false
		}
	}
	return number(node)
}

func number(node any) (float64, bool) {
	var value float64
	switch n := node.(type) {
	case float64:
		value = n
	case string:
		parsed, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		if err != nil {
			return 0, false
		}
		value = parsed
	default:
		return 0, false
	}
	return value, !math.IsNaN(value) && !math.IsInf(value, 0)
}
