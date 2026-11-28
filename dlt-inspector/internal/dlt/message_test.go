package dlt

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestOriginalTopic(t *testing.T) {
	tests := []struct {
		name    string
		headers []kafka.Header
		want    string
	}{
		{"no header -> default", nil, "order.placed"},
		{"main topic", []kafka.Header{{Key: "kafka_dlt-original-topic", Value: []byte("order.placed")}}, "order.placed"},
		{"retry topic stripped", []kafka.Header{{Key: "kafka_dlt-original-topic", Value: []byte("order.placed-retry-4")}}, "order.placed"},
		{"legacy header", []kafka.Header{{Key: "kafka_original-topic", Value: []byte("other-retry")}}, "other"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := OriginalTopic(tc.headers, "order.placed"); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParseID(t *testing.T) {
	tests := []struct {
		id      string
		p       int
		o       int64
		wantErr bool
	}{
		{"0-0", 0, 0, false},
		{"2-1234", 2, 1234, false},
		{"abc", 0, 0, true},
		{"-1-3", 0, 0, true},
		{"1-x", 0, 0, true},
	}
	for _, tc := range tests {
		t.Run(tc.id, func(t *testing.T) {
			p, o, err := ParseID(tc.id)
			if (err != nil) != tc.wantErr || p != tc.p || o != tc.o {
				t.Fatalf("ParseID(%q) = %d,%d,%v", tc.id, p, o, err)
			}
		})
	}
}

func TestBuildReplayKeepsIdempotencyKey(t *testing.T) {
	tests := []struct {
		name    string
		headers []kafka.Header
		value   string
	}{
		{"event-id header kept", []kafka.Header{
			{Key: "event-id", Value: []byte("11111111-1111-4111-8111-111111111111")},
			{Key: "traceparent", Value: []byte("00-abc-def-01")},
			{Key: "kafka_dlt-exception-message", Value: []byte("boom")},
		}, `{"eventId":"11111111-1111-4111-8111-111111111111","orderId":"o","userId":"u","items":[{}]}`},
		{"event-id restored from payload", []kafka.Header{
			{Key: "kafka_dlt-original-topic", Value: []byte("order.placed-retry-2")},
		}, `{"eventId":"11111111-1111-4111-8111-111111111111","orderId":"o","userId":"u","items":[{}]}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := FromKafka(kafka.Message{Partition: 1, Offset: 9, Key: []byte("k"), Value: []byte(tc.value), Headers: tc.headers}, "order.placed")
			out := BuildReplay(m, "order.placed-dlt")

			if out.Topic != "order.placed" || string(out.Key) != "k" || string(out.Value) != tc.value {
				t.Fatalf("record changed: topic=%s key=%s value=%s", out.Topic, out.Key, out.Value)
			}
			if got := header(out.Headers, IdempotencyHeader); got != "11111111-1111-4111-8111-111111111111" {
				t.Fatalf("event-id = %q", got)
			}
			if got := header(out.Headers, RedrivenFromHeader); got != "order.placed-dlt:1:9" {
				t.Fatalf("redriven-from = %q", got)
			}
			for _, h := range out.Headers {
				if len(h.Key) > 6 && h.Key[:6] == "kafka_" {
					t.Fatalf("spring header %s leaked into replay", h.Key)
				}
			}
		})
	}
}

type countingPub struct {
	n                     atomic.Int64
	inFlight, maxInFlight atomic.Int64
	failIDs               map[string]bool
}

func (c *countingPub) Publish(ctx context.Context, m Message) error {
	cur := c.inFlight.Add(1)
	defer c.inFlight.Add(-1)
	for {
		old := c.maxInFlight.Load()
		if cur <= old || c.maxInFlight.CompareAndSwap(old, cur) {
			break
		}
	}
	time.Sleep(2 * time.Millisecond)
	if c.failIDs[m.ID] {
		return errors.New("nope")
	}
	c.n.Add(1)
	return nil
}

func TestReplayAllWorkerPool(t *testing.T) {
	msgs := make([]Message, 40)
	for i := range msgs {
		msgs[i] = Message{ID: MessageID(0, int64(i)), Replayable: true}
	}
	msgs[3].Replayable = false

	tests := []struct {
		name         string
		workers      int
		failIDs      map[string]bool
		wantReplayed int64
		wantFailed   int64
	}{
		{"1 worker", 1, nil, 39, 0},
		{"8 workers", 8, nil, 39, 0},
		{"8 workers with failures", 8, map[string]bool{"0-1": true, "0-2": true}, 37, 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pub := &countingPub{failIDs: tc.failIDs}
			r := &Replayer{Pub: pub, Metrics: &Metrics{}}
			res := r.ReplayAll(context.Background(), msgs, tc.workers, false)
			if res.Replayed != tc.wantReplayed || res.Failed != tc.wantFailed || res.Skipped != 1 {
				t.Fatalf("got %+v", res)
			}
			if pub.maxInFlight.Load() > int64(tc.workers) {
				t.Fatalf("max in flight %d > workers %d", pub.maxInFlight.Load(), tc.workers)
			}
			if r.Metrics.Replayed.Load() != tc.wantReplayed || r.Metrics.Failed.Load() != tc.wantFailed {
				t.Fatalf("metrics off: replayed=%d failed=%d", r.Metrics.Replayed.Load(), r.Metrics.Failed.Load())
			}
		})
	}
}

func TestReplayableAndIdempotencyKeyForBothPipelines(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		headers    []kafka.Header
		replayable bool
		wantKey    string
	}{
		{"order event keeps its event-id header", `{"eventId":"e-1","orderId":"o","userId":"u","items":[{}]}`,
			[]kafka.Header{{Key: "event-id", Value: []byte("e-1")}}, true, "e-1"},
		{"meter reading is replayable, keyed by meter and timestamp",
			`{"meterId":"MTR-000001","ts":"2026-11-25T10:00:00Z","kwh":0.4,"voltage":230.1}`, nil, true,
			"MTR-000001@2026-11-25T10:00:00Z"},
		{"meter reading with non-numeric kwh is not replayable",
			`{"meterId":"MTR-000001","ts":"2026-11-25T10:00:00Z","kwh":"N/A","voltage":230.1}`, nil, false,
			"MTR-000001@2026-11-25T10:00:00Z"},
		{"truncated json is not replayable", `{"meterId":"MTR-000001","ts":`, nil, false, ""},
		{"poison pill", `{"corrupt":true}`, nil, false, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := FromKafka(kafka.Message{Value: []byte(tc.value), Headers: tc.headers}, "meter.readings")
			if m.Replayable != tc.replayable {
				t.Fatalf("replayable = %v, want %v", m.Replayable, tc.replayable)
			}
			if m.EventID != tc.wantKey {
				t.Fatalf("idempotency key = %q, want %q", m.EventID, tc.wantKey)
			}
		})
	}
}
