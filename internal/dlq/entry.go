package dlq

import "github.com/LYH2263/go-eventbus/internal/event"

// Entry is one dead-letter record.
type Entry struct {
	Envelope *event.Envelope
	Reason   string
}
