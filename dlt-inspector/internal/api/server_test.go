package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"dlt-inspector/internal/dlt"
)

var now = time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

type fakeSource struct{ msgs []dlt.Message }

func (f *fakeSource) List(_ context.Context, limit int) ([]dlt.Message, error) {
	out := append([]dlt.Message(nil), f.msgs...)
	if limit > 0 && limit < len(out) {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeSource) Get(_ context.Context, p int, o int64) (dlt.Message, error) {
	for _, m := range f.msgs {
		if m.Partition == p && m.Offset == o {
			return m, nil
		}
	}
	return dlt.Message{}, dlt.ErrNotFound
}

type fakePublisher struct {
	mu   sync.Mutex
	sent map[string]int // eventId -> times published
	fail bool
}

func (f *fakePublisher) Publish(_ context.Context, m dlt.Message) error {
	if f.fail {
		return errors.New("broker down")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent[m.EventID]++
	return nil
}

func msg(p int, o int64, eventID string, replayable bool) dlt.Message {
	return dlt.Message{
		ID: dlt.MessageID(p, o), Partition: p, Offset: o, Key: "user-1", EventID: eventID,
		OriginalTopic: "order.placed", ErrorReason: "db down", Replayable: replayable,
		DeadLetteredAt: now.Add(-90 * time.Second),
	}
}

func newServer(pub *fakePublisher) *Server {
	m := &dlt.Metrics{}
	return &Server{
		Source: &fakeSource{msgs: []dlt.Message{
			msg(0, 0, "e-1", true),
			msg(1, 5, "e-2", true),
			msg(2, 7, "", false), // poison pill
		}},
		Replayer:       &dlt.Replayer{Pub: pub, Metrics: m, DLTTopic: "order.placed-dlt"},
		Metrics:        m,
		DefaultWorkers: 8,
		MaxWorkers:     64,
		RequestTimeout: 5 * time.Second,
		Now:            func() time.Time { return now },
		Log:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestRoutes(t *testing.T) {
	tests := []struct {
		name        string
		method      string
		path        string
		failPublish bool
		wantStatus  int
		wantBody    []string
	}{
		{"health", "GET", "/health", false, 200, []string{`"status":"ok"`}},
		{"metrics", "GET", "/metrics", false, 200, []string{"dlt_messages_seen_total 0", "dlt_messages_replayed_total 0", "dlt_replay_failed_total 0"}},
		{"list all", "GET", "/dlt/messages", false, 200, []string{`"count":3`, `"key":"user-1"`, `"errorReason":"db down"`, `"ageSeconds":90`}},
		{"list limit", "GET", "/dlt/messages?limit=1", false, 200, []string{`"count":1`}},
		{"list bad limit", "GET", "/dlt/messages?limit=x", false, 400, []string{"limit must be"}},
		{"replay one", "POST", "/dlt/replay/1-5", false, 200, []string{`"status":"replayed"`, `"eventId":"e-2"`, `"topic":"order.placed"`}},
		{"replay bad id", "POST", "/dlt/replay/abc", false, 400, []string{"partition"}},
		{"replay missing", "POST", "/dlt/replay/0-99", false, 404, []string{"no DLT message"}},
		{"replay poison refused", "POST", "/dlt/replay/2-7", false, 422, []string{"force=true"}},
		{"replay poison forced", "POST", "/dlt/replay/2-7?force=true", false, 200, []string{`"status":"replayed"`}},
		{"replay publish fails", "POST", "/dlt/replay/0-0", true, 502, []string{"broker down"}},
		{"replay all", "POST", "/dlt/replay-all?workers=8", false, 200, []string{`"total":3`, `"replayed":2`, `"skipped":1`, `"workers":8`}},
		{"replay all incl invalid", "POST", "/dlt/replay-all?workers=1&includeInvalid=true", false, 200, []string{`"replayed":3`, `"skipped":0`}},
		{"replay all fails", "POST", "/dlt/replay-all", true, 207, []string{`"failed":2`}},
		{"replay all bad workers", "POST", "/dlt/replay-all?workers=0", false, 400, []string{"workers must be"}},
		{"wrong method", "GET", "/dlt/replay-all", false, 405, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pub := &fakePublisher{sent: map[string]int{}, fail: tc.failPublish}
			ts := httptest.NewServer(newServer(pub).Routes())
			defer ts.Close()

			req, _ := http.NewRequest(tc.method, ts.URL+tc.path, nil)
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, _ := io.ReadAll(res.Body)

			if res.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", res.StatusCode, tc.wantStatus, body)
			}
			for _, want := range tc.wantBody {
				if !strings.Contains(string(body), want) {
					t.Errorf("body missing %q: %s", want, body)
				}
			}
		})
	}
}

func TestReplayAllPublishesEachEventOnceAndCountsMetrics(t *testing.T) {
	pub := &fakePublisher{sent: map[string]int{}}
	s := newServer(pub)
	h := s.Routes()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/dlt/replay-all?workers=4", nil))
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	for _, id := range []string{"e-1", "e-2"} {
		if pub.sent[id] != 1 {
			t.Errorf("event %s published %d times, want 1", id, pub.sent[id])
		}
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{"dlt_messages_seen_total 3", "dlt_messages_replayed_total 2", "dlt_replay_failed_total 0"} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("metrics missing %q:\n%s", want, rec.Body)
		}
	}
}
