package service

import (
	"context"
	"errors"
	"net/url"

	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

const (
	dailyInterval = "1day"
	dailyDepth    = "400"
)

type Lookup func(date string) (float64, bool)

type Source func(ctx context.Context, client *marketdata.Client, symbol string, op rules.Operand) (Lookup, error)

var sources = map[string]Source{
	"price":     priceSource,
	"indicator": indicatorSource,
	"field":     fieldSource,
}

var excludedParams = map[string]bool{"name": true, "interval": true, "output": true}

func dailyParams() url.Values {
	return url.Values{"interval": {dailyInterval}, "outputsize": {dailyDepth}}
}

func priceSource(ctx context.Context, client *marketdata.Client, symbol string, _ rules.Operand) (Lookup, error) {
	return lookup(ctx, client, "time_series", symbol, dailyParams(), "close")
}

func indicatorSource(ctx context.Context, client *marketdata.Client, symbol string, op rules.Operand) (Lookup, error) {
	params := dailyParams()
	for key, value := range op.Params {
		if !excludedParams[key] {
			params.Set(key, value)
		}
	}
	return lookup(ctx, client, op.Params["name"], symbol, params, rules.IndicatorOutput(op.Params))
}

func lookup(ctx context.Context, client *marketdata.Client, endpoint, symbol string, params url.Values, field string) (Lookup, error) {
	series, err := client.Series(ctx, endpoint, symbol, params)
	if errors.Is(err, marketdata.ErrNoData) {
		return func(string) (float64, bool) { return 0, false }, nil
	}
	if err != nil {
		return nil, err
	}
	byDate := make(map[string]float64, len(series.Rows))
	for _, row := range series.Rows {
		if value, ok := row.Values.Get(field); ok {
			byDate[row.Date] = value
		}
	}
	return func(date string) (float64, bool) {
		value, ok := byDate[date]
		return value, ok
	}, nil
}
