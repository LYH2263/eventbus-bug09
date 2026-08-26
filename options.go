package eventbus

import "time"

// Option configures a Hub.
type Option func(*Hub)

// WithAckTimeout sets pending delivery ack window.
func WithAckTimeout(d time.Duration) Option {
	return func(h *Hub) {
		if d > 0 {
			h.ackTimeout = d
		}
	}
}

// WithMaxWorkers sets concurrent dispatch workers.
func WithMaxWorkers(n int) Option {
	return func(h *Hub) {
		if n > 0 {
			h.maxWorkers = n
		}
	}
}

// WithDLQCapacity limits dead-letter queue size.
func WithDLQCapacity(n int) Option {
	return func(h *Hub) {
		if n > 0 {
			h.dlqCap = n
		}
	}
}

func applyDispatchOpts(h *Hub) {
	if h.core != nil {
		h.core.SetDispatchWorkers(h.maxWorkers)
	}
}
