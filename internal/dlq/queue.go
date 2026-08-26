package dlq

import (
	"sync"

	"github.com/LYH2263/go-eventbus/internal/event"
)

// Queue stores dead-letter events.
type Queue struct {
	mu      sync.Mutex
	cap     int
	entries []Entry
}

func NewQueue(cap int) *Queue {
	return &Queue{cap: cap, entries: make([]Entry, 0, cap)}
}

func (q *Queue) Push(env *event.Envelope, reason string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := Entry{Envelope: env, Reason: reason}
	if len(q.entries) >= q.cap {
		q.entries = q.entries[1:]
	}
	q.entries = append(q.entries, e)
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.entries)
}

func (q *Queue) Snapshot() []Entry {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Entry, len(q.entries))
	copy(out, q.entries)
	return out
}
