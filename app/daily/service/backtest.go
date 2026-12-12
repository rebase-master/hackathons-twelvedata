package service

import (
	"context"

	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

type BacktestAlert struct {
	Symbol      string
	TriggeredAt string
	Values      rules.Values
}

func (s *Service) Backtest(ctx context.Context, rule rules.Rule, days int) ([]BacktestAlert, error) {
	if err := rule.Condition.StreamIndicatorError(); err != nil {
		return nil, err
	}
	history := make([][]Day, len(rule.Symbols))
	err := Each(ctx, maxParallel, len(rule.Symbols), func(ctx context.Context, i int) error {
		var err error
		history[i], err = s.Days(ctx, rule.Symbols[i], rule.Condition)
		return err
	})
	if err != nil {
		return nil, err
	}
	alerts := []BacktestAlert{}
	for i, symbol := range rule.Symbols {
		alerts = append(alerts, replay(rule.Condition, symbol, history[i], days)...)
	}
	return alerts, nil
}

func replay(c rules.Condition, symbol string, history []Day, days int) []BacktestAlert {
	start := max(0, len(history)-days)
	state := prime(c, history[:start])
	var alerts []BacktestAlert
	for _, day := range history[start:] {
		next, fired, used := c.Evaluate(state, day.Values)
		state = next
		if fired {
			alerts = append(alerts, BacktestAlert{Symbol: symbol, TriggeredAt: day.Date, Values: used})
		}
	}
	return alerts
}

func prime(c rules.Condition, before []Day) rules.State {
	switch len(before) {
	case 0:
		return rules.State{}
	case 1:
		return c.Seed(before[0].Values)
	}
	state, _, _ := c.Evaluate(c.Seed(before[len(before)-2].Values), before[len(before)-1].Values)
	return state
}
