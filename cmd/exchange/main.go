// Command exchange runs the matching engine with its REST and WebSocket APIs.
// It is configured through environment variables; see config.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/wielandtech-labs/exchange-sim/api"
	"github.com/wielandtech-labs/exchange-sim/engine"
	"github.com/wielandtech-labs/exchange-sim/feed"
)

const (
	shutdownTimeout = 10 * time.Second // Per shutdown step

	// gcPercent lets the heap grow to 5 times the live data between collections,
	// against 2 times by default. Every collection stops the world twice, for as long
	// as the kernel takes to run the threads involved, so fewer means fewer long pauses.
	gcPercent = 400
)

func main() {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration:\n%v\n", err)
		os.Exit(2)
	}
	log := cfg.logger(os.Stdout)
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(gcPercent)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := listenAndRun(ctx, cfg, log); err != nil {
		log.Error("exchange failed", "error", err)
		os.Exit(1)
	}
}

func listenAndRun(ctx context.Context, cfg config, log *slog.Logger) error {
	apiListener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.apiPort))
	if err != nil {
		return err
	}
	metricsListener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.metricsPort))
	if err != nil {
		_ = apiListener.Close()
		return err
	}
	return run(ctx, cfg, log, apiListener, metricsListener)
}

// run serves until ctx is canceled or a server fails, then shuts down in
// dependency order: clients first, then matching, then the output consumers.
func run(ctx context.Context, cfg config, log *slog.Logger, apiListener, metricsListener net.Listener) error {
	reg := prometheus.NewRegistry()
	registerRuntimeMetrics(reg)
	httpLog := slog.NewLogLogger(log.Handler(), slog.LevelWarn)
	metrics := promhttp.HandlerFor(reg, promhttp.HandlerOpts{ErrorLog: httpLog})

	ex := engine.NewExchange(cfg.symbols, engine.ExchangeConfig{
		InboxSize:     cfg.inboxSize,
		OutputBufSize: cfg.outputBufSize,
		Registerer:    reg,
		Logger:        log.With("component", "engine"),
	})
	hub := feed.NewHub(ex.Symbols(), log.With("component", "feed"))
	srv := api.NewServer(ex, hub, api.Config{
		RateLimitRPS:   cfg.rateLimitRPS,
		RateLimitBurst: cfg.rateBurst,
		Metrics:        metrics,
		Registerer:     reg,
		Logger:         log.With("component", "api"),
	})

	// Matching stalls unless all three outputs are drained, so these consumers
	// run until the exchange closes its outputs.
	var consumers sync.WaitGroup
	consumers.Add(2)
	go func() { defer consumers.Done(); hub.Run(ex.Trades(), ex.L2Updates()) }()
	go func() { defer consumers.Done(); srv.Run() }()

	// Not derived from ctx: canceling this discards queued orders.
	engineCtx, abortEngine := context.WithCancel(context.Background())
	defer abortEngine()
	ex.Start(engineCtx)

	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", metrics)
	apiHTTP, metricsHTTP := newHTTPServer(srv, httpLog), newHTTPServer(metricsMux, httpLog)
	failed := make(chan error, 2)
	go func() { failed <- apiHTTP.Serve(apiListener) }()
	go func() { failed <- metricsHTTP.Serve(metricsListener) }()

	srv.SetReady(true)
	log.Info("exchange started", "symbols", ex.Symbols(),
		"api_addr", apiListener.Addr().String(), "metrics_addr", metricsListener.Addr().String())

	var err error
	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	log.Info("shutting down")
	srv.SetReady(false)
	err = errors.Join(err, shutdownHTTP(apiHTTP))
	srv.Close()

	abort := time.AfterFunc(shutdownTimeout, abortEngine)
	ex.Stop()
	abort.Stop()
	consumers.Wait()

	err = errors.Join(err, shutdownHTTP(metricsHTTP))
	log.Info("exchange stopped", "dropped_events", ex.Dropped())
	return err
}

func newHTTPServer(h http.Handler, errorLog *log.Logger) *http.Server {
	// Upgraded WebSocket connections are exempt from these and manage their own.
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          errorLog,
	}
}

func shutdownHTTP(s *http.Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		_ = s.Close()
		return fmt.Errorf("http shutdown: %w", err)
	}
	return nil
}
