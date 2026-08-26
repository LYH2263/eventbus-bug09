package dispatch

import (
	"context"
	"errors"
	"sync"

	"github.com/LYH2263/go-eventbus/internal/ack"
	"github.com/LYH2263/go-eventbus/internal/dlq"
	"github.com/LYH2263/go-eventbus/internal/event"
	"github.com/LYH2263/go-eventbus/internal/registry"
	"github.com/LYH2263/go-eventbus/internal/router"
)

var ErrHandler = errors.New("dispatch: handler error")

// Dispatcher fans out events to subscription handlers.
type Dispatcher struct {
	reg    *registry.SubscriberRegistry
	ack    *ack.Tracker
	dlq    *dlq.Queue
	router *router.TopicRouter
	workers int
	pool   *WorkerPool
	stopCh chan struct{}
	once   sync.Once
}

func NewDispatcher(reg *registry.SubscriberRegistry, tracker *ack.Tracker, q *dlq.Queue) *Dispatcher {
	d := &Dispatcher{
		reg:     reg,
		ack:     tracker,
		dlq:     q,
		workers: 4,
		stopCh:  make(chan struct{}),
	}
	d.pool = NewWorkerPool(d.workers)
	return d
}

func (d *Dispatcher) SetRouter(r *router.TopicRouter) {
	d.router = r
}

func (d *Dispatcher) SetWorkers(n int) {
	if n > 0 {
		d.workers = n
		d.pool = NewWorkerPool(n)
	}
}

func DefaultPoolSize(n int) int { return n }

// Dispatch delivers an envelope to the given subscription ids.
func (d *Dispatcher) Dispatch(ctx context.Context, env *event.Envelope, subIDs []string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	delivered := 0
	for _, subID := range subIDs {
		h, ok := d.reg.Handler(subID)
		if !ok {
			continue
		}
		delivery := &Delivery{
			ID:       ack.DeliveryID(env.ID, subID),
			Envelope: env,
			SubID:    subID,
		}
		// Register the ack lease so a later Ack/Nack can look this delivery up
		// by its key (eventID:subID). Without this, Confirm returns ErrUnknown.
		d.ack.Register(env, subID)
		err := d.pool.Run(ctx, func() error {
			return h(delivery.Envelope)
		})
		if err != nil {
			if errors.Is(err, ErrHandler) {
				return delivered, err
			}
			return delivered, err
		}
		delivered++
	}
	return delivered, nil
}

// DispatchSync invokes handler inline (used in tests).
func (d *Dispatcher) DispatchSync(ctx context.Context, env *event.Envelope, subID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h, ok := d.reg.Handler(subID)
	if !ok {
		return registry.ErrUnknown
	}
	delivery := &Delivery{
		ID:       ack.DeliveryID(env.ID, subID),
		Envelope: env,
		SubID:    subID,
	}
	// Register the ack lease for synchronous dispatch as well.
	d.ack.Register(env, subID)
	err := h(delivery.Envelope)
	if err != nil {
		return err
	}
	return nil
}

func (d *Dispatcher) Stop() {
	d.once.Do(func() { close(d.stopCh) })
}
