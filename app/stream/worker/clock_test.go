package worker

import (
	"testing"
	"time"
)

func TestStamp(t *testing.T) {
	minute := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	at := func(d time.Duration) time.Time { return minute.Add(d) }
	tests := []struct {
		name                       string
		received, previous, expect time.Time
	}{
		{"inside the minute uses the receive time", at(20 * time.Second), time.Time{}, at(20 * time.Second)},
		{"first instant of the minute", at(0), time.Time{}, at(0)},
		{"before the minute is clamped to its start", at(-5 * time.Second), time.Time{}, at(0)},
		{"after the minute is clamped to its last millisecond", at(75 * time.Second), time.Time{}, at(time.Minute - time.Millisecond)},
		{"exactly at the end of the minute is clamped", at(time.Minute), time.Time{}, at(time.Minute - time.Millisecond)},
		{"later than the previous tick keeps its time", at(20 * time.Second), at(10 * time.Second), at(20 * time.Second)},
		{"equal to the previous tick moves one millisecond on", at(20 * time.Second), at(20 * time.Second), at(20*time.Second + time.Millisecond)},
		{"earlier than the previous tick moves after it", at(5 * time.Second), at(20 * time.Second), at(20*time.Second + time.Millisecond)},
		{"ordering wins over the minute bound", at(75 * time.Second), at(time.Minute - time.Millisecond), at(time.Minute)},
		{"seeded from a stored time after the minute", at(30 * time.Second), at(2 * time.Minute), at(2*time.Minute + time.Millisecond)},
	}
	for _, tc := range tests {
		if got := Stamp(minute, tc.received, tc.previous); !got.Equal(tc.expect) {
			t.Errorf("%s: got %s, want %s", tc.name, got.Format(time.RFC3339Nano), tc.expect.Format(time.RFC3339Nano))
		}
	}
}
