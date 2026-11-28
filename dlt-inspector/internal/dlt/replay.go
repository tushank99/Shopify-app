package dlt

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics are process-wide counters exposed on /metrics.
type Metrics struct {
	Seen     atomic.Int64
	Replayed atomic.Int64
	Failed   atomic.Int64
}

// Result summarises one replay-all run.
type Result struct {
	Total      int      `json:"total"`
	Replayed   int64    `json:"replayed"`
	Failed     int64    `json:"failed"`
	Skipped    int      `json:"skipped"` // not replayable (poison pills) and includeInvalid=false
	Workers    int      `json:"workers"`
	DurationMs float64  `json:"durationMs"`
	Errors     []string `json:"errors,omitempty"` // first few failures
}

const maxReportedErrors = 10

// Replayer re-publishes DLT messages with a bounded goroutine worker pool.
type Replayer struct {
	Pub      Publisher
	Metrics  *Metrics
	DLTTopic string
}

// ReplayOne publishes a single message and updates the counters.
func (r *Replayer) ReplayOne(ctx context.Context, m Message) error {
	if err := r.Pub.Publish(ctx, m); err != nil {
		r.Metrics.Failed.Add(1)
		return err
	}
	r.Metrics.Replayed.Add(1)
	return nil
}

// ReplayAll fans msgs out to `workers` goroutines. Cancelling ctx (timeout or shutdown) stops handing out
// new work; messages already being published finish or fail with the context error.
func (r *Replayer) ReplayAll(ctx context.Context, msgs []Message, workers int, includeInvalid bool) Result {
	if workers < 1 {
		workers = 1
	}
	res := Result{Total: len(msgs), Workers: workers}

	todo := make([]Message, 0, len(msgs))
	for _, m := range msgs {
		if m.Replayable || includeInvalid {
			todo = append(todo, m)
		} else {
			res.Skipped++
		}
	}

	var (
		replayed, failed atomic.Int64
		errMu            sync.Mutex
		wg               sync.WaitGroup
		jobs             = make(chan Message)
	)

	start := time.Now()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for m := range jobs {
				if err := r.ReplayOne(ctx, m); err != nil {
					failed.Add(1)
					errMu.Lock()
					if len(res.Errors) < maxReportedErrors {
						res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", m.ID, err))
					}
					errMu.Unlock()
					continue
				}
				replayed.Add(1)
			}
		}()
	}

feed:
	for i, m := range todo {
		select {
		case jobs <- m:
		case <-ctx.Done():
			// Count what was never attempted as failed so totals add up.
			n := int64(len(todo) - i)
			failed.Add(n)
			r.Metrics.Failed.Add(n)
			errMu.Lock()
			res.Errors = append(res.Errors, fmt.Sprintf("stopped: %v (%d not attempted)", ctx.Err(), n))
			errMu.Unlock()
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	res.Replayed = replayed.Load()
	res.Failed = failed.Load()
	res.DurationMs = float64(time.Since(start).Microseconds()) / 1000
	return res
}
