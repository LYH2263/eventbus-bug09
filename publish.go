package eventbus

import (
	"context"
	"time"
)

// Publish routes an event to matching subscribers and registers ack tracking.
func (h *Hub) Publish(ctx context.Context, topic string, payload []byte) (string, error) {
	if h.closed.Load() {
		return "", ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, n, err := h.core.Publish(ctx, topic, payload, nil)
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	h.stats.Published++
	h.stats.Delivered += int64(n)
	h.mu.Unlock()
	return id, nil
}

// PublishWithMeta publishes with metadata attached to the envelope.
func (h *Hub) PublishWithMeta(ctx context.Context, topic string, payload []byte, meta map[string]string) (string, error) {
	if h.closed.Load() {
		return "", ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, n, err := h.core.Publish(ctx, topic, payload, meta)
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	h.stats.Published++
	h.stats.Delivered += int64(n)
	h.mu.Unlock()
	return id, nil
}

func envelopeFromInternal(id, topic string, payload []byte, meta map[string]string) *Envelope {
	return &Envelope{
		ID:        id,
		Topic:     topic,
		Payload:   append([]byte(nil), payload...),
		Metadata:  meta,
		CreatedAt: time.Now(),
	}
}
