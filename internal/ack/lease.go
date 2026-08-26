package ack

import "time"

// LeaseTimer drives ack deadline sweeps.
type LeaseTimer struct {
	Interval time.Duration
}

func NewLeaseTimer(d time.Duration) *LeaseTimer {
	return &LeaseTimer{Interval: d}
}
