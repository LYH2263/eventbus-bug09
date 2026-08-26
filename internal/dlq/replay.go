package dlq

import (
	"context"

	"github.com/LYH2263/go-eventbus/internal/event"
)

// Replayer replays DLQ entries back to a publish func.
type Replayer struct {
	q *Queue
}

func NewReplayer(q *Queue) *Replayer {
	return &Replayer{q: q}
}

func (r *Replayer) Replay(ctx context.Context, publish func(context.Context, *event.Envelope) error) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	snap := r.q.Snapshot()
	n := 0
	for _, e := range snap {
		if err := publish(ctx, e.Envelope); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}
