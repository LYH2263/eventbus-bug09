package ack

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/LYH2263/go-eventbus/internal/event"
)

var (
	ErrUnknown = fmt.Errorf("ack: unknown delivery")
	ErrExpired = fmt.Errorf("ack: lease expired")
)

// Tracker manages pending delivery acknowledgements.
type Tracker struct {
	mu      sync.Mutex
	pending map[string]*Pending
	timeout time.Duration
}

func NewTracker(timeout time.Duration) *Tracker {
	return &Tracker{
		pending: make(map[string]*Pending),
		timeout: timeout,
	}
}

func (t *Tracker) Register(eventID, subID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := deliveryKey(eventID, subID)
	t.pending[key] = &Pending{
		EventID: eventID,
		SubID:   subID,
		Until:   time.Now().Add(t.timeout),
		State:   StatePending,
	}
}

func (t *Tracker) Confirm(ctx context.Context, deliveryID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.pending[deliveryID]
	if !ok {
		return ErrUnknown
	}
	if time.Now().After(p.Until) {
		delete(t.pending, deliveryID)
		return ErrExpired
	}
	if p.State != StatePending {
		return fmt.Errorf("ack: invalid state")
	}
	p.State = StateAcked
	delete(t.pending, deliveryID)
	return nil
}

func (t *Tracker) Reject(deliveryID string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.pending, deliveryID)
	return nil
}

func (t *Tracker) Pending(deliveryID string) (*Pending, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.pending[deliveryID]
	if !ok {
		return nil, false
	}
	env := &event.Envelope{ID: p.EventID, Topic: p.SubID}
	return &Pending{EventID: p.EventID, SubID: p.SubID, Envelope: env, State: p.State}, true
}

func deliveryKey(eventID, subID string) string {
	return DeliveryID(eventID, subID)
}

// DeliveryID builds the ack key for an event/subscriber pair.
func DeliveryID(eventID, subID string) string {
	return eventID + ":" + subID
}

func LeaseWindow(d time.Duration) time.Duration { return d }
