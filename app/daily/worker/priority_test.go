package worker

import (
	"context"
	"fmt"
	"testing"
	"time"

	daily "github.com/rebase-master/hackathons-twelvedata/app/daily/service"
)

func TestLoadBacktestAnswersWhileFundamentalsFillTheQueue(t *testing.T) {
	if testing.Short() {
		t.Skip("load run")
	}
	for _, arrival := range []int{549, 600} {
		t.Run(fmt.Sprint(arrival), func(t *testing.T) {
			rig := newLoadRig(t)
			rig.populate(loadRules, 1)
			rule, err := rig.in.rules.Create(context.Background(), "interactive", []byte(`{"symbols":["BT0001"],"condition":`+leaf(rsiOperand(0), "lt", `{"value":60}`)+`}`))
			if err != nil {
				t.Fatal(err)
			}
			service := daily.New(rig.client)
			waited := make(chan time.Duration, 1)
			go func() {
				rig.api.waitServed(t, arrival)
				started := rig.clock.Now()
				if _, err := service.Backtest(context.Background(), rule, 30); err != nil {
					t.Error(err)
				}
				waited <- rig.clock.Now().Sub(started)
			}()
			took, first := rig.sweep()
			wait := <-waited
			t.Logf("backtest sent after %d provider requests: answered after %s simulated; pass %s simulated, %d requests",
				arrival, wait.Round(time.Second), took.Round(time.Second), first.requests)
			if wait > 30*time.Second {
				t.Fatalf("backtest waited %s", wait)
			}
		})
	}
}
