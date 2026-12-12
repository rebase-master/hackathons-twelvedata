package worker

import "time"

func Stamp(minute, received, previous time.Time) time.Time {
	end := minute.Add(time.Minute - time.Millisecond)
	at := received
	switch {
	case received.Before(minute):
		at = minute
	case received.After(end):
		at = end
	}
	if at.After(previous) {
		return at
	}
	return previous.Add(time.Millisecond)
}
