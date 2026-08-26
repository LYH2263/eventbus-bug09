package hubcore

import (
	"context"
	"sync"
	"time"

	"github.com/LYH2263/go-eventbus/internal/ack"
	"github.com/LYH2263/go-eventbus/internal/dispatch"
	"github.com/LYH2263/go-eventbus/internal/dlq"
	"github.com/LYH2263/go-eventbus/internal/event"
	"github.com/LYH2263/go-eventbus/internal/registry"
	"github.com/LYH2263/go-eventbus/internal/router"
)

const DefaultAckTimeout = 30 * time.Second

// HandlerFn is the internal delivery callback.
type HandlerFn func(env *EnvelopeView) error

// EnvelopeView is passed to subscribers inside core.
type EnvelopeView struct {
	ID       string
	Topic    string
	Payload  []byte
	Metadata map[string]string
}

// Core wires router, registry, dispatch, ack and dlq.
type Core struct {
	router   *router.TopicRouter
	registry *registry.SubscriberRegistry
	ack      *ack.Tracker
	dlq      *dlq.Queue
	dispatch *dispatch.Dispatcher

	mu     sync.RWMutex
	closed bool
}

// New creates a fully wired event bus core.
func New() *Core {
	r := router.NewTopicRouter()
	reg := registry.NewSubscriberRegistry()
	tracker := ack.NewTracker(DefaultAckTimeout)
	q := dlq.NewQueue(1024)
	d := dispatch.NewDispatcher(reg, tracker, q)
	c := &Core{
		router:   r,
		registry: reg,
		ack:      tracker,
		dlq:      q,
		dispatch: d,
	}
	d.SetRouter(r)
	return c
}

func (c *Core) SetDispatchWorkers(n int) {
	c.dispatch.SetWorkers(n)
}

// DLQ exposes the dead-letter queue for diagnostics and replay tooling.
func (c *Core) DLQ() *dlq.Queue {
	return c.dlq
}

// Publish matches topic, dispatches to subscribers, registers ack leases.
func (c *Core) Publish(ctx context.Context, topic string, payload []byte, meta map[string]string) (string, int, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	if topic == "" {
		return "", 0, event.ErrInvalidTopic
	}
	env := event.NewEnvelope(topic, payload, meta)
	subs, err := c.router.Match(topic)
	if err != nil {
		return "", 0, err
	}
	if len(subs) == 0 {
		ids := c.registry.Lookup(topic)
		if len(ids) == 0 {
			return env.ID, 0, nil
		}
		subs = ids
	}
	n, err := c.dispatchDeliver(ctx, env, subs)
	if err != nil {
		return "", 0, err
	}
	return env.ID, n, nil
}

func (c *Core) dispatchDeliver(ctx context.Context, env *event.Envelope, subs []string) (int, error) {
	return c.dispatch.Dispatch(ctx, env, subs)
}

// Subscribe registers pattern and handler in registry and router.
func (c *Core) Subscribe(ctx context.Context, pattern string, h HandlerFn) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	sub, err := c.registry.Register(ctx, pattern, func(env *event.Envelope) error {
		view := &EnvelopeView{
			ID:       env.ID,
			Topic:    env.Topic,
			Payload:  append([]byte(nil), env.Payload...),
			Metadata: env.Metadata,
		}
		return h(view)
	})
	if err != nil {
		return "", err
	}
	if err := c.router.Bind(pattern, sub.ID); err != nil {
		_ = c.registry.RollbackRegister(sub.ID)
		return "", err
	}
	return sub.ID, nil
}

// Unsubscribe removes subscription from registry and router.
func (c *Core) Unsubscribe(ctx context.Context, subID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	pattern, ok := c.registry.Pattern(subID)
	if !ok {
		return registry.ErrUnknown
	}
	if err := c.registry.Unregister(subID); err != nil {
		return err
	}
	return c.router.Unbind(pattern, subID)
}

func (c *Core) Ack(ctx context.Context, deliveryID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.ack.Confirm(ctx, deliveryID)
}

func (c *Core) Nack(ctx context.Context, deliveryID, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p, ok := c.ack.Pending(deliveryID)
	if !ok {
		return ack.ErrUnknown
	}
	c.dlq.Push(p.Envelope, reason)
	return c.ack.Reject(deliveryID)
}

func (c *Core) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.dispatch.Stop()
	return nil
}

// RouteAndDispatch exposes match+dispatch for diagnostics and tests.
func (c *Core) RouteAndDispatch(ctx context.Context, topic string, payload []byte) (int, error) {
	env := event.NewEnvelope(topic, payload, nil)
	subs, err := c.router.Match(topic)
	if err != nil {
		return 0, err
	}
	if len(subs) == 0 {
		subs = c.registry.Lookup(topic)
	}
	return c.dispatchDeliver(ctx, env, subs)
}

// RawDispatch invokes the dispatcher without pre-checks (for tests).
func (c *Core) RawDispatch(ctx context.Context, env *event.Envelope, subs []string) (int, error) {
	return c.dispatch.Dispatch(ctx, env, subs)
}

// RegistryHasGhost reports whether registry still holds entries.
func (c *Core) RegistryHasGhost() bool {
	return c.registry.Len() > 0
}

// LookupTopic reports whether registry index still lists topic.
func (c *Core) LookupTopic(topic string) bool {
	return len(c.registry.Lookup(topic)) > 0
}

// DispatchSync delivers one event to a subscription synchronously.
func (c *Core) DispatchSync(ctx context.Context, env *event.Envelope, subID string) error {
	return c.dispatch.DispatchSync(ctx, env, subID)
}
