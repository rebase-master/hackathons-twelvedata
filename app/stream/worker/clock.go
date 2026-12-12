package worker

import "time"

func Stamp(received, previous time.Time) time.Time {
	if received.After(previous) {
		return received
	}
	return previous.Add(time.Millisecond)
}
