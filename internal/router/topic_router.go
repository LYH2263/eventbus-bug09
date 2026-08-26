package router

import (
	"fmt"
	"strings"
	"sync"
)

// TopicRouter maps topic patterns to subscription ids.
type TopicRouter struct {
	mu      sync.RWMutex
	exact   map[string][]string
	wild    *WildcardIndex
	matcher *Matcher
}

// NewTopicRouter creates an empty router.
func NewTopicRouter() *TopicRouter {
	return &TopicRouter{
		exact:   make(map[string][]string),
		wild:    NewWildcardIndex(),
		matcher: NewMatcher(),
	}
}

// Bind associates a subscription id with a topic pattern.
func (r *TopicRouter) Bind(pattern, subID string) error {
	if pattern == "" {
		return fmt.Errorf("router: empty pattern")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if strings.Contains(pattern, "*") || strings.Contains(pattern, "#") {
		return r.wild.Add(pattern, subID)
	}
	r.exact[pattern] = append(r.exact[pattern], subID)
	return nil
}

// Unbind removes a subscription from a pattern.
func (r *TopicRouter) Unbind(pattern, subID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if strings.Contains(pattern, "*") || strings.Contains(pattern, "#") {
		return r.wild.Remove(pattern, subID)
	}
	list := r.exact[pattern]
	out := list[:0]
	for _, id := range list {
		if id != subID {
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		delete(r.exact, pattern)
	} else {
		r.exact[pattern] = out
	}
	return nil
}

// Match returns subscription ids for a concrete topic.
func (r *TopicRouter) Match(topic string) ([]string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	seen := make(map[string]struct{})
	var out []string
	for _, id := range r.exact[topic] {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	for _, id := range r.wild.Match(topic) {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return r.matcher.Dedupe(out), nil
}
