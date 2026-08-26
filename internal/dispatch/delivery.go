package dispatch

import "github.com/LYH2263/go-eventbus/internal/event"

// Delivery is one subscriber invocation.
type Delivery struct {
	ID       string
	Envelope *event.Envelope
	SubID    string
}
