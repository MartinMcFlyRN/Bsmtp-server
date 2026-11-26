package main

import "time"

// limiter spaces events evenly: with N per hour, one event every 1h/N.
// It is not goroutine-safe; the Queue guards it with its mutex.
type limiter struct {
	interval time.Duration // 0 = unlimited
	next     time.Time     // earliest time the next event is allowed
}

func newLimiter(perHour int) *limiter {
	if perHour <= 0 {
		return &limiter{}
	}
	return &limiter{interval: time.Hour / time.Duration(perHour)}
}

// ready reports whether an event is allowed at now.
func (l *limiter) ready(now time.Time) bool { return !l.next.After(now) }

// take consumes one slot at now.
func (l *limiter) take(now time.Time) {
	if l.interval == 0 {
		return
	}
	if l.next.Before(now) {
		l.next = now
	}
	l.next = l.next.Add(l.interval)
}
