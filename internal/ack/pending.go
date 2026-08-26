package ack

import (
	"time"

	"github.com/LYH2263/go-eventbus/internal/event"
)

type State int

const (
	StatePending State = iota
	StateAcked
	StateRejected
)

// Pending tracks one in-flight delivery acknowledgement.
type Pending struct {
	EventID  string
	SubID    string
	Until    time.Time
	State    State
	Envelope *event.Envelope
}
