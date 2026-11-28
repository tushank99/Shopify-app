// dlt-inspector: list order.placed-dlt and safely replay it onto order.placed.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"dlt-inspector/internal/api"
	"dlt-inspector/internal/dlt"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	brokers := splitCSV(env("KAFKA_BROKERS", "localhost:9092"))
	dltTopic := env("DLT_TOPIC", "order.placed-dlt")
	defaultTopic := env("DEFAULT_TOPIC", "order.placed")
	port := env("PORT", "8097")
	workers := envInt("REPLAY_WORKERS", 8)
	reqTimeout := envDuration("REQUEST_TIMEOUT", 2*time.Minute)
	shutdownTimeout := envDuration("SHUTDOWN_TIMEOUT", 20*time.Second)

	metrics := &dlt.Metrics{}
	pub := dlt.NewKafkaPublisher(brokers, dltTopic)
	defer pub.Close()

	srv := &api.Server{
		Source:         &dlt.KafkaSource{Brokers: brokers, Topic: dltTopic, DefaultTopic: defaultTopic},
		Replayer:       &dlt.Replayer{Pub: pub, Metrics: metrics, DLTTopic: dltTopic},
		Metrics:        metrics,
		DefaultWorkers: workers,
		MaxWorkers:     64,
		RequestTimeout: reqTimeout,
		Now:            time.Now,
		Log:            log,
	}

	// baseCtx is the parent of every request context. It is cancelled only if graceful shutdown runs out of
	// time, which tells in-flight replay workers to stop picking up new messages.
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()

	httpSrv := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Info("dlt-inspector listening", "port", port, "brokers", brokers, "dltTopic", dltTopic, "workers", workers)
		errCh <- httpSrv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			os.Exit(1)
		}
	case <-sigCtx.Done():
		log.Info("shutting down", "timeout", shutdownTimeout.String())
		shCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := httpSrv.Shutdown(shCtx); err != nil {
			log.Warn("graceful shutdown timed out; cancelling in-flight requests", "err", err)
			cancelBase()
			_ = httpSrv.Close()
		}
	}
	log.Info("stopped")
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(env(k, "")); err == nil && v > 0 {
		return v
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(env(k, "")); err == nil && v > 0 {
		return v
	}
	return def
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
