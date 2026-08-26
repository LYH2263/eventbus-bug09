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

// Register records a pending delivery and stores a copy of the envelope so
// that a later Ack/Nack and DLQ replay can correlate it back to the original
// event. The key matches what Confirm/Pending/Reject look up.
func (t *Tracker) Register(env *event.Envelope, subID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := deliveryKey(env.ID, subID)
	t.pending[key] = &Pending{
		EventID: env.ID,
		SubID:   subID,
		Until:   time.Now().Add(t.timeout),
		State:   StatePending,
		Envelope: &event.Envelope{
			ID:        env.ID,
			Topic:     env.Topic,
			Payload:   append([]byte(nil), env.Payload...),
			Metadata:  event.CloneMeta(env.Metadata),
			CreatedAt: env.CreatedAt,
		},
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
	return &Pending{
		EventID:  p.EventID,
		SubID:    p.SubID,
		Until:    p.Until,
		State:    p.State,
		Envelope: p.Envelope,
	}, true
}

func deliveryKey(eventID, subID string) string {
	return DeliveryID(eventID, subID)
}

// DeliveryID builds the ack key for an event/subscriber pair.
func DeliveryID(eventID, subID string) string {
	return eventID + ":" + subID
}

func LeaseWindow(d time.Duration) time.Duration { return d }
