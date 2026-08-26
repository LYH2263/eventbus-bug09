package registry

import "time"

// Lease tracks subscription renewal windows.
type Lease struct {
	SubID   string
	Expires time.Time
}

func NewLease(subID string, ttl time.Duration) *Lease {
	return &Lease{SubID: subID, Expires: time.Now().Add(ttl)}
}

func (l *Lease) Valid() bool {
	return time.Now().Before(l.Expires)
}
