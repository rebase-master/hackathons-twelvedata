package worker

import (
	"testing"
	"time"
)

func TestStamp(t *testing.T) {
	base := time.Date(2026, 12, 12, 15, 0, 20, 0, time.UTC)
	tests := []struct {
		name                       string
		received, previous, expect time.Time
	}{
		{"first tick of a symbol keeps the receive time", base, time.Time{}, base},
		{"later than the previous tick keeps its time", base, base.Add(-10 * time.Second), base},
		{"equal to the previous tick moves one millisecond on", base, base, base.Add(time.Millisecond)},
		{"earlier than the previous tick moves after it", base.Add(-15 * time.Second), base, base.Add(time.Millisecond)},
		{"seeded from a stored time after the receive time", base, base.Add(2 * time.Minute), base.Add(2*time.Minute + time.Millisecond)},
		{"receive time is not clamped into any minute", base.Add(3 * time.Hour), base, base.Add(3 * time.Hour)},
	}
	for _, tc := range tests {
		if got := Stamp(tc.received, tc.previous); !got.Equal(tc.expect) {
			t.Errorf("%s: got %s, want %s", tc.name, got.Format(time.RFC3339Nano), tc.expect.Format(time.RFC3339Nano))
		}
	}
}
