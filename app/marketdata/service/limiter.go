package service

import (
	"context"
	"sync"
	"time"
)

const promotionPoll = time.Second

type Limiter struct {
	limit   int
	reserve int
	now     func() time.Time
	wait    func(ctx context.Context, d time.Duration) error
	mu      sync.Mutex
	window  time.Time
	used    int
}

func NewLimiter(limit int, now func() time.Time) *Limiter {
	return NewTimedLimiter(limit, now, sleep)
}

func NewTimedLimiter(limit int, now func() time.Time, wait func(ctx context.Context, d time.Duration) error) *Limiter {
	return &Limiter{limit: limit, reserve: limit / 10, now: now, wait: wait}
}

func (l *Limiter) Acquire(ctx context.Context, urgent func() bool) error {
	for {
		isUrgent := urgent()
		delay, ok := l.take(isUrgent)
		if ok {
			return nil
		}
		if !isUrgent {
			delay = min(delay, promotionPoll)
		}
		if err := l.wait(ctx, delay); err != nil {
			return err
		}
	}
}

func (l *Limiter) Sync(sentAt time.Time, creditsLeft int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.current(sentAt) {
		return
	}
	l.used = max(l.used, l.limit-creditsLeft)
}

func (l *Limiter) Exhaust(sentAt time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.current(sentAt) {
		return
	}
	l.used = l.limit
}

func (l *Limiter) take(urgent bool) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll()
	ceiling := l.limit
	if !urgent {
		ceiling -= l.reserve
	}
	if l.used < ceiling {
		l.used++
		return 0, true
	}
	return l.window.Add(time.Minute).Sub(l.now()), false
}

func (l *Limiter) current(sentAt time.Time) bool {
	l.roll()
	return sentAt.Truncate(time.Minute).Equal(l.window)
}

func (l *Limiter) roll() {
	if window := l.now().Truncate(time.Minute); !window.Equal(l.window) {
		l.window = window
		l.used = 0
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
