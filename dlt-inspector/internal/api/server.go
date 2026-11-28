// Package api is the REST surface of the DLT inspector.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"dlt-inspector/internal/dlt"
)

type Server struct {
	Source         dlt.Source
	Replayer       *dlt.Replayer
	Metrics        *dlt.Metrics
	DefaultWorkers int
	MaxWorkers     int
	RequestTimeout time.Duration
	Now            func() time.Time
	Log            *slog.Logger
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /dlt/messages", s.listMessages)
	mux.HandleFunc("POST /dlt/replay/{id}", s.replayOne)
	mux.HandleFunc("POST /dlt/replay-all", s.replayAll)
	return mux
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP dlt_messages_seen_total DLT records read by list and replay calls.\n")
	fmt.Fprintf(w, "# TYPE dlt_messages_seen_total counter\ndlt_messages_seen_total %d\n", s.Metrics.Seen.Load())
	fmt.Fprintf(w, "# HELP dlt_messages_replayed_total DLT records re-published to their original topic.\n")
	fmt.Fprintf(w, "# TYPE dlt_messages_replayed_total counter\ndlt_messages_replayed_total %d\n", s.Metrics.Replayed.Load())
	fmt.Fprintf(w, "# HELP dlt_replay_failed_total DLT replays that failed.\n")
	fmt.Fprintf(w, "# TYPE dlt_replay_failed_total counter\ndlt_replay_failed_total %d\n", s.Metrics.Failed.Load())
}

func (s *Server) withTimeout(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), s.RequestTimeout)
}

// GET /dlt/messages?limit=100
func (s *Server) listMessages(w http.ResponseWriter, r *http.Request) {
	limit, err := intParam(r, "limit", 100, 0, 100000)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := s.withTimeout(r)
	defer cancel()

	msgs, err := s.Source.List(ctx, limit)
	if err != nil {
		s.Log.Error("list dlt", "err", err)
		writeError(w, http.StatusBadGateway, "reading DLT failed: "+err.Error())
		return
	}
	s.Metrics.Seen.Add(int64(len(msgs)))
	now := s.Now()
	for i := range msgs {
		msgs[i].AgeSeconds = now.Sub(msgs[i].DeadLetteredAt).Round(time.Millisecond).Seconds()
	}
	if msgs == nil {
		msgs = []dlt.Message{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(msgs), "messages": msgs})
}

// POST /dlt/replay/{id}?force=true
func (s *Server) replayOne(w http.ResponseWriter, r *http.Request) {
	partition, offset, err := dlt.ParseID(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := s.withTimeout(r)
	defer cancel()

	m, err := s.Source.Get(ctx, partition, offset)
	if errors.Is(err, dlt.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no DLT message "+r.PathValue("id"))
		return
	}
	if err != nil {
		writeError(w, http.StatusBadGateway, "reading DLT failed: "+err.Error())
		return
	}
	s.Metrics.Seen.Add(1)

	if !m.Replayable && r.URL.Query().Get("force") != "true" {
		writeError(w, http.StatusUnprocessableEntity,
			"message is not a valid order.placed event and would dead-letter again; pass force=true to replay anyway")
		return
	}
	if err := s.Replayer.ReplayOne(ctx, m); err != nil {
		s.Log.Error("replay", "id", m.ID, "err", err)
		writeError(w, http.StatusBadGateway, "publish failed: "+err.Error())
		return
	}
	s.Log.Info("replayed", "id", m.ID, "eventId", m.EventID, "topic", m.OriginalTopic)
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "replayed", "id": m.ID, "eventId": m.EventID, "topic": m.OriginalTopic,
	})
}

// POST /dlt/replay-all?workers=8&includeInvalid=false&limit=0
func (s *Server) replayAll(w http.ResponseWriter, r *http.Request) {
	workers, err := intParam(r, "workers", s.DefaultWorkers, 1, s.MaxWorkers)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	limit, err := intParam(r, "limit", 0, 0, 1000000)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	includeInvalid := r.URL.Query().Get("includeInvalid") == "true"

	ctx, cancel := s.withTimeout(r)
	defer cancel()

	msgs, err := s.Source.List(ctx, limit)
	if err != nil {
		writeError(w, http.StatusBadGateway, "reading DLT failed: "+err.Error())
		return
	}
	s.Metrics.Seen.Add(int64(len(msgs)))

	res := s.Replayer.ReplayAll(ctx, msgs, workers, includeInvalid)
	s.Log.Info("replay-all", "total", res.Total, "replayed", res.Replayed, "failed", res.Failed,
		"skipped", res.Skipped, "workers", res.Workers, "durationMs", res.DurationMs)
	status := http.StatusOK
	if res.Failed > 0 {
		status = http.StatusMultiStatus
	}
	writeJSON(w, status, res)
}

func intParam(r *http.Request, name string, def, min, max int) (int, error) {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < min || v > max {
		return 0, fmt.Errorf("%s must be an integer between %d and %d", name, min, max)
	}
	return v, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
