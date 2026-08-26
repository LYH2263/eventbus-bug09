package registry

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/LYH2263/go-eventbus/internal/event"
)

var (
	ErrUnknown    = fmt.Errorf("registry: unknown subscription")
	ErrDuplicate  = fmt.Errorf("registry: duplicate subscription")
)

// Handler processes one event envelope for a subscription.
type Handler func(env *event.Envelope) error

// SubscriberRegistry tracks active handlers keyed by subscription id.
type SubscriberRegistry struct {
	mu        sync.RWMutex
	subs      map[string]*Subscription
	byTopic   map[string][]string
	nextID    atomic.Uint64
}

func NewSubscriberRegistry() *SubscriberRegistry {
	return &SubscriberRegistry{
		subs:    make(map[string]*Subscription),
		byTopic: make(map[string][]string),
	}
}

// Register adds a handler for a topic pattern.
func (r *SubscriberRegistry) Register(ctx context.Context, pattern string, h Handler) (*Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	id := fmt.Sprintf("sub-%d", r.nextID.Add(1))
	for _, existing := range r.subs {
		if existing.Pattern == pattern && existing.Handler != nil {
			return nil, ErrDuplicate
		}
	}
	sub := &Subscription{ID: id, Pattern: pattern, Handler: h, Active: true}
	r.subs[id] = sub
	r.byTopic[pattern] = append(r.byTopic[pattern], id)
	return sub, nil
}

// RollbackRegister removes a partially registered subscription.
func (r *SubscriberRegistry) RollbackRegister(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	sub, ok := r.subs[id]
	if !ok {
		return nil
	}
	delete(r.subs, id)
	list := r.byTopic[sub.Pattern]
	out := list[:0]
	for _, sid := range list {
		if sid != id {
			out = append(out, sid)
		}
	}
	if len(out) == 0 {
		delete(r.byTopic, sub.Pattern)
	} else {
		r.byTopic[sub.Pattern] = out
	}
	return nil
}

func (r *SubscriberRegistry) Unregister(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	sub, ok := r.subs[id]
	if !ok {
		return ErrUnknown
	}
	delete(r.subs, id)
	list := r.byTopic[sub.Pattern]
	out := list[:0]
	for _, sid := range list {
		if sid != id {
			out = append(out, sid)
		}
	}
	if len(out) == 0 {
		delete(r.byTopic, sub.Pattern)
	} else {
		r.byTopic[sub.Pattern] = out
	}
	sub.Active = false
	return nil
}

func (r *SubscriberRegistry) Lookup(topic string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []string
	for pattern, ids := range r.byTopic {
		if pattern == topic {
			out = append(out, ids...)
		}
	}
	return out
}

func (r *SubscriberRegistry) Pattern(id string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	sub, ok := r.subs[id]
	if !ok {
		return "", false
	}
	return sub.Pattern, true
}

func (r *SubscriberRegistry) Handler(id string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	sub, ok := r.subs[id]
	if !ok || !sub.Active {
		return nil, false
	}
	return sub.Handler, true
}

func (r *SubscriberRegistry) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.subs)
}
