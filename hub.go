package eventbus

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/LYH2263/go-eventbus/internal/hubcore"
)

// Hub coordinates topic routing, subscription registry, dispatch and ack.
type Hub struct {
	core       *hubcore.Core
	ackTimeout time.Duration
	maxWorkers int
	dlqCap     int

	mu     sync.RWMutex
	closed atomic.Bool
	stats  Stats
}

// New constructs a Hub with default wiring.
func New(opts ...Option) *Hub {
	h := &Hub{
		core:       hubcore.New(),
		ackTimeout: hubcore.DefaultAckTimeout,
		maxWorkers: 8,
		dlqCap:     1024,
	}
	for _, o := range opts {
		o(h)
	}
	applyDispatchOpts(h)
	return h
}

// Close stops accepting new publish/subscribe work.
func (h *Hub) Close() error {
	if !h.closed.CompareAndSwap(false, true) {
		return nil
	}
	return h.core.Close()
}

// Core exposes the internal orchestrator for diagnostics.
func (h *Hub) Core() *hubcore.Core {
	return h.core
}
