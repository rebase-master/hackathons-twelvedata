package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
)

const maxUserIDLen = 128

var ErrNotFound = errors.New("rule not found")

type Service struct {
	repo     *repository.Rules
	now      func() time.Time
	mu       sync.RWMutex
	bySymbol map[string][]Rule
	byID     map[string]Rule
	onChange []func()
}

func New(ctx context.Context, repo *repository.Rules) (*Service, error) {
	s := &Service{repo: repo, now: time.Now, bySymbol: map[string][]Rule{}, byID: map[string]Rule{}}
	records, err := repo.All(ctx)
	if err != nil {
		return nil, err
	}
	for _, rec := range records {
		rule, err := fromRecord(rec)
		if err != nil {
			return nil, err
		}
		s.index(rule)
	}
	return s, nil
}

func (s *Service) Create(ctx context.Context, userID string, body []byte) (Rule, error) {
	if err := ValidateUser(userID); err != nil {
		return Rule{}, err
	}
	rule, err := ParseRule(body)
	if err != nil {
		return Rule{}, err
	}
	id, err := newRuleID()
	if err != nil {
		return Rule{}, err
	}
	rule.RuleID = id
	rule.UserID = userID
	rule.CreatedAt = s.now().UTC().Truncate(time.Millisecond)
	if err := s.repo.Insert(ctx, toRecord(rule)); err != nil {
		return Rule{}, err
	}
	s.index(rule)
	s.notify()
	return rule, nil
}

func (s *Service) List(ctx context.Context, userID string) ([]Rule, error) {
	if err := ValidateUser(userID); err != nil {
		return nil, err
	}
	records, err := s.repo.ListByUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	rules := make([]Rule, 0, len(records))
	for _, rec := range records {
		rule, err := fromRecord(rec)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	if err := ValidateUser(userID); err != nil {
		return err
	}
	deleted, err := s.repo.Delete(ctx, userID, ruleID)
	if err != nil {
		return err
	}
	if !deleted {
		return ErrNotFound
	}
	s.unindex(ruleID)
	s.notify()
	return nil
}

func (s *Service) Get(userID, ruleID string) (Rule, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rule, ok := s.byID[ruleID]
	if !ok || rule.UserID != userID {
		return Rule{}, ErrNotFound
	}
	return rule, nil
}

func (s *Service) Rules(symbol string) []Rule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.bySymbol[symbol]
}

func (s *Service) Symbols(mode Mode) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var symbols []string
	for symbol, rules := range s.bySymbol {
		for _, rule := range rules {
			if rule.Mode == mode {
				symbols = append(symbols, symbol)
				break
			}
		}
	}
	return symbols
}

func (s *Service) OnChange(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onChange = append(s.onChange, fn)
}

func (s *Service) index(rule Rule) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byID[rule.RuleID] = rule
	for _, symbol := range rule.Symbols {
		s.bySymbol[symbol] = append(append([]Rule{}, s.bySymbol[symbol]...), rule)
	}
}

func (s *Service) unindex(ruleID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rule, ok := s.byID[ruleID]
	if !ok {
		return
	}
	delete(s.byID, ruleID)
	for _, symbol := range rule.Symbols {
		kept := make([]Rule, 0, len(s.bySymbol[symbol]))
		for _, other := range s.bySymbol[symbol] {
			if other.RuleID != ruleID {
				kept = append(kept, other)
			}
		}
		if len(kept) == 0 {
			delete(s.bySymbol, symbol)
			continue
		}
		s.bySymbol[symbol] = kept
	}
}

func (s *Service) notify() {
	s.mu.RLock()
	hooks := append([]func(){}, s.onChange...)
	s.mu.RUnlock()
	for _, fn := range hooks {
		fn()
	}
}

func ValidateUser(userID string) error {
	if n := utf8.RuneCountInString(userID); n < 1 || n > maxUserIDLen {
		return invalid("user_id: received %d characters; send 1 to %d characters", n, maxUserIDLen)
	}
	return nil
}

func newRuleID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func toRecord(rule Rule) repository.Record {
	return repository.Record{
		RuleID: rule.RuleID, UserID: rule.UserID, Name: rule.Name, Symbols: rule.Symbols,
		Condition: rule.Raw, Mode: rule.Mode.String(), CreatedAt: rule.CreatedAt,
	}
}

func fromRecord(rec repository.Record) (Rule, error) {
	cond, raw, err := parseCondition(rec.Condition)
	if err != nil {
		return Rule{}, err
	}
	mode, err := classify(cond, rec.Symbols)
	if err != nil {
		return Rule{}, err
	}
	return Rule{
		RuleID: rec.RuleID, UserID: rec.UserID, Name: rec.Name, Symbols: rec.Symbols,
		Condition: cond, Raw: raw, Mode: mode, CreatedAt: rec.CreatedAt,
	}, nil
}
