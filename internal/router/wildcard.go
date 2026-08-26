package router

import (
	"strings"
	"sync"
)

type wildcardEntry struct {
	pattern string
	ids     []string
}

// WildcardIndex stores MQTT-style patterns.
type WildcardIndex struct {
	mu      sync.RWMutex
	entries []wildcardEntry
}

func NewWildcardIndex() *WildcardIndex {
	return &WildcardIndex{}
}

func (w *WildcardIndex) Add(pattern, subID string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range w.entries {
		if w.entries[i].pattern == pattern {
			w.entries[i].ids = append(w.entries[i].ids, subID)
			return nil
		}
	}
	w.entries = append(w.entries, wildcardEntry{pattern: pattern, ids: []string{subID}})
	return nil
}

func (w *WildcardIndex) Remove(pattern, subID string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range w.entries {
		if w.entries[i].pattern != pattern {
			continue
		}
		ids := w.entries[i].ids[:0]
		for _, id := range w.entries[i].ids {
			if id != subID {
				ids = append(ids, id)
			}
		}
		w.entries[i].ids = ids
		return nil
	}
	return nil
}

func (w *WildcardIndex) Match(topic string) []string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	var out []string
	parts := strings.Split(topic, "/")
	for _, e := range w.entries {
		if wildcardMatch(e.pattern, parts) {
			out = append(out, e.ids...)
		}
	}
	return out
}

func wildcardMatch(pattern string, topicParts []string) bool {
	patParts := strings.Split(pattern, "/")
	return matchParts(patParts, topicParts)
}

func matchParts(pat, top []string) bool {
	for len(pat) > 0 && len(top) > 0 {
		if pat[0] == "#" {
			return true
		}
		if pat[0] != "*" && pat[0] != top[0] {
			return false
		}
		pat = pat[1:]
		top = top[1:]
	}
	return len(pat) == 0 && len(top) == 0
}
