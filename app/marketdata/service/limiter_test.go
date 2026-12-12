package service

import (
	"context"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
}

func newClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 12, 10, 0, 20, 0, time.UTC)}
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) set(now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = now
}

func (f *fakeClock) Wait(_ context.Context, d time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.waits = append(f.waits, d)
	f.now = f.now.Add(d)
	return nil
}

func newTestLimiter(limit int) (*Limiter, *fakeClock) {
	clock := newClock()
	limiter := NewLimiter(limit, clock.Now)
	limiter.wait = clock.Wait
	return limiter, clock
}

func TestLimiterAllowsLimitPerMinuteThenWaitsForNextMinute(t *testing.T) {
	limiter, clock := newTestLimiter(3)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := limiter.Acquire(ctx, urgent); err != nil {
			t.Fatal(err)
		}
	}
	if len(clock.waits) != 0 {
		t.Fatalf("waited before the limit: %v", clock.waits)
	}
	if err := limiter.Acquire(ctx, urgent); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 1 || clock.waits[0] != 40*time.Second {
		t.Fatalf("waits = %v, want one wait until the next minute", clock.waits)
	}
	if got := clock.Now(); !got.Equal(time.Date(2026, 12, 12, 10, 1, 0, 0, time.UTC)) {
		t.Fatalf("now = %v", got)
	}
}

func TestLimiterSyncTakesTheServerCount(t *testing.T) {
	limiter, clock := newTestLimiter(610)
	limiter.Sync(clock.Now(), 0)
	if err := limiter.Acquire(context.Background(), urgent); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 1 {
		t.Fatalf("a spent minute must make the caller wait: %v", clock.waits)
	}
	limiter.Sync(clock.Now(), 600)
	for i := 0; i < 10; i++ {
		_ = limiter.Acquire(context.Background(), urgent)
	}
	if len(clock.waits) != 1 {
		t.Fatalf("10 credits were left: %v", clock.waits)
	}
}

func TestLimiterExhaustBlocksUntilNextMinute(t *testing.T) {
	limiter, clock := newTestLimiter(610)
	limiter.Exhaust(clock.Now())
	if err := limiter.Acquire(context.Background(), urgent); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 1 || clock.waits[0] != 40*time.Second {
		t.Fatalf("waits = %v", clock.waits)
	}
}

func TestLimiterAcquireHonoursContext(t *testing.T) {
	limiter := NewLimiter(1, time.Now)
	ctx, cancel := context.WithCancel(context.Background())
	if err := limiter.Acquire(ctx, urgent); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := limiter.Acquire(ctx, urgent); err == nil {
		t.Fatal("a cancelled context must stop the wait")
	}
}

func TestLimiterIgnoresAServerCountHigherThanItsOwn(t *testing.T) {
	limiter, clock := newTestLimiter(610)
	limiter.Sync(clock.Now(), 100)
	limiter.Sync(clock.Now(), 300)
	for i := 0; i < 101; i++ {
		if err := limiter.Acquire(context.Background(), urgent); err != nil {
			t.Fatal(err)
		}
	}
	if len(clock.waits) != 1 {
		t.Fatalf("a late response with a higher credit count must not give credits back; waits = %v", clock.waits)
	}
}

func TestLimiterAdoptsALowerServerCount(t *testing.T) {
	limiter, clock := newTestLimiter(610)
	for i := 0; i < 5; i++ {
		_ = limiter.Acquire(context.Background(), urgent)
	}
	limiter.Sync(clock.Now(), 20)
	for i := 0; i < 21; i++ {
		_ = limiter.Acquire(context.Background(), urgent)
	}
	if len(clock.waits) != 1 {
		t.Fatalf("only 20 credits were left; waits = %v", clock.waits)
	}
}

func urgent() bool { return true }

func background() bool { return false }

func TestBackgroundCallersLeaveAShareOfTheMinuteToUrgentOnes(t *testing.T) {
	limiter, clock := newTestLimiter(20)
	for i := 0; i < 18; i++ {
		if err := limiter.Acquire(context.Background(), background); err != nil {
			t.Fatal(err)
		}
	}
	if len(clock.waits) != 0 {
		t.Fatalf("waited too early: %v", clock.waits)
	}
	if err := limiter.Acquire(context.Background(), urgent); err != nil {
		t.Fatal(err)
	}
	if err := limiter.Acquire(context.Background(), urgent); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 0 {
		t.Fatalf("urgent callers must use the reserved credits at once: %v", clock.waits)
	}
	if err := limiter.Acquire(context.Background(), background); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) == 0 {
		t.Fatal("a background caller must wait once only the reserve is left")
	}
}

func TestBackgroundWaiterIsPromotedWithinASecond(t *testing.T) {
	limiter, clock := newTestLimiter(20)
	for i := 0; i < 18; i++ {
		_ = limiter.Acquire(context.Background(), background)
	}
	polls := 0
	promoted := func() bool {
		polls++
		return polls > 1
	}
	if err := limiter.Acquire(context.Background(), promoted); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 1 || clock.waits[0] > time.Second {
		t.Fatalf("a promoted waiter must not sleep until the next minute: %v", clock.waits)
	}
}

func TestLimiterIgnoresAResponseToARequestSentInAnEarlierMinute(t *testing.T) {
	limiter, clock := newTestLimiter(610)
	sent := clock.Now()
	clock.set(sent.Add(time.Minute))
	limiter.Sync(sent, 0)
	limiter.Exhaust(sent)
	if err := limiter.Acquire(context.Background(), urgent); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 0 {
		t.Fatalf("a late answer about the last minute must not spend this one: %v", clock.waits)
	}
}
