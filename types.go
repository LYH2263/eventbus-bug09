package eventbus

import "time"

// Handler processes a delivered event envelope.
type Handler func(env *Envelope) error

// Envelope is the public view of a routed event.
type Envelope struct {
	ID        string
	Topic     string
	Payload   []byte
	Metadata  map[string]string
	CreatedAt time.Time
}

// Subscription describes an active topic binding.
type Subscription struct {
	ID      string
	Topic   string
	Pattern string
	Active  bool
}

// Stats exposes hub counters.
type Stats struct {
	Published  int64
	Delivered  int64
	Acked      int64
	Nacked     int64
	DLQEntries int64
	Subs       int64
}
