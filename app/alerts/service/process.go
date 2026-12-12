package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

type Event struct {
	Symbol string
	At     time.Time
	Daily  bool
	Values rules.Values
	Seed   rules.Values
}

type Service struct {
	repo *repository.Alerts
	now  func() time.Time
}

func New(repo *repository.Alerts) *Service { return &Service{repo: repo, now: time.Now} }

func (s *Service) Process(ctx context.Context, tx *sql.Tx, ev Event, rs []rules.Rule) error {
	for _, rule := range rs {
		if (rule.Mode == rules.ModeDaily) != ev.Daily {
			continue
		}
		if err := s.evaluate(ctx, tx, ev, rule); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) evaluate(ctx context.Context, tx *sql.Tx, ev Event, rule rules.Rule) error {
	stored, found, err := s.repo.State(ctx, tx, rule.RuleID, ev.Symbol)
	if err != nil {
		return err
	}
	if found && ev.Daily && !ev.At.After(stored.LastAt) {
		return nil
	}
	start, err := s.start(rule, ev, stored, found)
	if err != nil {
		return err
	}
	next, fired, used := rule.Condition.Evaluate(start, ev.Values)
	if fired {
		stored.Fired++
		alert, err := s.alert(rule, ev, used, stored.Fired)
		if err != nil {
			return err
		}
		if err := s.repo.Insert(ctx, tx, alert); err != nil {
			return err
		}
	}
	prev, err := encodePrev(next.Prev)
	if err != nil {
		return err
	}
	return s.repo.SaveState(ctx, tx, rule.RuleID, ev.Symbol,
		repository.State{LastTrue: next.True, Prev: prev, LastAt: ev.At, Fired: stored.Fired})
}

func (s *Service) start(rule rules.Rule, ev Event, stored repository.State, found bool) (rules.State, error) {
	switch {
	case found:
		prev, err := decodePrev(stored.Prev)
		return rules.State{True: stored.LastTrue, Prev: prev}, err
	case ev.Daily && ev.Seed != nil:
		return rule.Condition.Seed(ev.Seed), nil
	}
	return rules.State{}, nil
}

func (s *Service) alert(rule rules.Rule, ev Event, used rules.Values, firing int) (repository.Alert, error) {
	vals, err := json.Marshal(used)
	if err != nil {
		return repository.Alert{}, err
	}
	return repository.Alert{
		RuleID: rule.RuleID, UserID: rule.UserID, Symbol: ev.Symbol, TriggeredAt: ev.At,
		DetectedAt: s.now(), Vals: string(vals), Firing: firing,
	}, nil
}

func encodePrev(prev map[string]rules.Pair) (string, error) {
	pairs := make(map[string][2]float64, len(prev))
	for path, pair := range prev {
		pairs[path] = [2]float64{pair.Left, pair.Right}
	}
	out, err := json.Marshal(pairs)
	return string(out), err
}

func decodePrev(raw string) (map[string]rules.Pair, error) {
	var pairs map[string][2]float64
	if err := json.Unmarshal([]byte(raw), &pairs); err != nil {
		return nil, err
	}
	prev := make(map[string]rules.Pair, len(pairs))
	for path, pair := range pairs {
		prev[path] = rules.Pair{Left: pair[0], Right: pair[1]}
	}
	return prev, nil
}
