package service

import (
	"context"
	"errors"
	"strings"
	"time"

	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

const (
	evalPrefix  = "EVAL:"
	dateLayout  = "2006-01-02"
	maxParallel = 256
)

type UpstreamError struct{ Err error }

func (e *UpstreamError) Error() string { return "upstream: " + e.Err.Error() }

func (e *UpstreamError) Unwrap() error { return e.Err }

type Day struct {
	Date   string
	Values rules.Values
}

type Service struct {
	client *marketdata.Client
	now    func() time.Time
}

func New(client *marketdata.Client) *Service {
	return &Service{client: client, now: time.Now}
}

func (s *Service) Days(ctx context.Context, symbol string, c rules.Condition) ([]Day, error) {
	if strings.HasPrefix(symbol, evalPrefix) {
		return nil, nil
	}
	candles, err := s.client.Series(ctx, "time_series", symbol, dailyParams())
	if errors.Is(err, marketdata.ErrNoData) {
		return nil, nil
	}
	if err != nil {
		return nil, &UpstreamError{Err: err}
	}
	today := s.now().UTC().Format(dateLayout)
	var days []Day
	for _, row := range candles.Rows {
		if row.Date < today {
			days = append(days, Day{Date: row.Date, Values: rules.Values{}})
		}
	}
	operands := distinctOperands(c)
	lookups := make([]Lookup, len(operands))
	err = Each(ctx, maxParallel, len(operands), func(ctx context.Context, i int) error {
		source, known := sources[operands[i].Source]
		if !known {
			return nil
		}
		var lookupErr error
		lookups[i], lookupErr = source(ctx, s.client, symbol, operands[i])
		return lookupErr
	})
	if err != nil {
		return nil, &UpstreamError{Err: err}
	}
	for i, op := range operands {
		if lookups[i] == nil {
			continue
		}
		for _, day := range days {
			if value, ok := lookups[i](day.Date); ok {
				day.Values[op.Key] = value
			}
		}
	}
	return days, nil
}

func distinctOperands(c rules.Condition) []rules.Operand {
	seen := map[string]bool{}
	var operands []rules.Operand
	for _, leaf := range c.Leaves() {
		for _, op := range []rules.Operand{*leaf.Left, *leaf.Right} {
			if op.Key != "" && !seen[op.Key] {
				seen[op.Key] = true
				operands = append(operands, op)
			}
		}
	}
	return operands
}
