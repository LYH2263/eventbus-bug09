package eventbus

import (
	"context"

	"github.com/LYH2263/go-eventbus/internal/hubcore"
)

// Subscribe registers a handler for an exact topic or wildcard pattern.
func (h *Hub) Subscribe(ctx context.Context, pattern string, handler Handler) (string, error) {
	if h.closed.Load() {
		return "", ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, err := h.core.Subscribe(ctx, pattern, func(v *hubcore.EnvelopeView) error {
		return handler(&Envelope{
			ID: v.ID, Topic: v.Topic, Payload: v.Payload, Metadata: v.Metadata,
		})
	})
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	h.stats.Subs++
	h.mu.Unlock()
	return id, nil
}

// Unsubscribe removes a subscription by id.
func (h *Hub) Unsubscribe(ctx context.Context, subID string) error {
	if h.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.core.Unsubscribe(ctx, subID); err != nil {
		return err
	}
	h.mu.Lock()
	if h.stats.Subs > 0 {
		h.stats.Subs--
	}
	h.mu.Unlock()
	return nil
}
