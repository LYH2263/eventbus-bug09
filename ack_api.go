package eventbus

import "context"

// Ack confirms successful processing of a delivery.
func (h *Hub) Ack(ctx context.Context, deliveryID string) error {
	if h.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.core.Ack(ctx, deliveryID); err != nil {
		return err
	}
	h.mu.Lock()
	h.stats.Acked++
	h.mu.Unlock()
	return nil
}

// Nack rejects a delivery and moves it to DLQ when configured.
func (h *Hub) Nack(ctx context.Context, deliveryID, reason string) error {
	if h.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.core.Nack(ctx, deliveryID, reason); err != nil {
		return err
	}
	h.mu.Lock()
	h.stats.Nacked++
	h.stats.DLQEntries++
	h.mu.Unlock()
	return nil
}
