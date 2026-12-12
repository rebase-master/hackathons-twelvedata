package service

import (
	"testing"

	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

func daysOf(key string, values ...float64) []Day {
	days := make([]Day, len(values))
	for i, v := range values {
		days[i] = Day{Date: "2026-12-0" + string(rune('1'+i)), Values: rules.Values{}}
		if v >= 0 {
			days[i].Values[key] = v
		}
	}
	return days
}

func TestDailyUndefinedIndicatorIsFalseAndNeverACrossingOnItsFirstDefinedDay(t *testing.T) {
	const sma = `{"indicator":{"name":"sma","interval":"1day","time_period":3}}`
	crossing := mustRule(t, []string{"A"}, `{"left":`+sma+`,"op":"crosses_above","right":{"value":10}}`)
	key := crossing.Condition.Leaves()[0].Left.Key
	for _, op := range []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"} {
		rule := mustRule(t, []string{"A"}, `{"left":`+sma+`,"op":"`+op+`","right":{"value":10}}`)
		if got := replay(rule.Condition, "A", daysOf(key, -1, -1), 2); len(got) != 0 {
			t.Fatalf("%s fired on undefined values: %+v", op, got)
		}
	}
	anyRule := mustRule(t, []string{"A"}, `{"any":[{"left":`+sma+`,"op":"lt","right":{"value":10}},{"left":{"value":1},"op":"gt","right":{"value":0}}]}`)
	if got := replay(anyRule.Condition, "A", daysOf(key, -1, -1), 2); len(got) != 1 {
		t.Fatalf("any with a true sibling: %+v", got)
	}
	if got := replay(crossing.Condition, "A", daysOf(key, -1, -1, 20, 20, 20), 5); len(got) != 0 {
		t.Fatalf("first defined value above the level fired: %+v", got)
	}
	got := replay(crossing.Condition, "A", daysOf(key, -1, -1, 5, 40, 40), 5)
	if len(got) != 1 || got[0].TriggeredAt != "2026-12-04" {
		t.Fatalf("second defined day: %+v", got)
	}
}
