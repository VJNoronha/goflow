package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"goflow/internal/api"
	"goflow/internal/config"
	"goflow/internal/demo"
	"goflow/internal/jobs"
	"goflow/internal/observability"
	"goflow/internal/worker"
)

func main() {
	cfg := config.Load()
	logger := newLogger(cfg.LogLevel)

	var (
		serverMode = flag.Bool("server", cfg.ServerMode, "run HTTP server only")
		demoMode   = flag.Bool("demo", cfg.DemoMode, "run the job demo")
		workers    = flag.Int("workers", cfg.Workers, "number of workers to spin up")
		jobsCount  = flag.Int("jobs", cfg.Jobs, "jobs to submit in the demo")
		port       = flag.Int("port", cfg.Port, "HTTP API port")
		secret     = flag.String("secret", cfg.Secret, "JWT secret")
		dbPath     = flag.String("db", cfg.DBPath, "sqlite database path for durable job storage")
	)
	flag.Parse()

	var store jobs.Store = jobs.NewInMemoryStore()
	if *dbPath != "" {
		sqliteStore, err := jobs.NewSQLiteStore(*dbPath)
		if err != nil {
			logger.Error("failed to initialize sqlite store", "path", *dbPath, "error", err)
			os.Exit(1)
		}
		defer sqliteStore.Close()
		store = sqliteStore
		logger.Info("sqlite store initialized", "path", *dbPath)
	}

	manager := jobs.NewManager(store)
	metrics := observability.NewMetrics()
	_ = metrics
	server := api.NewServer(manager, *secret, logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *serverMode || !*demoMode {
		go func() {
			logger.Info("starting API server", "port", *port)
			if err := http.ListenAndServe(fmt.Sprintf(":%d", *port), server.Handler()); err != nil && err != http.ErrServerClosed {
				logger.Error("server exited", "error", err)
				stop()
			}
		}()
	}

	if *workers > 0 {
		for i := 0; i < *workers; i++ {
			w := worker.New(fmt.Sprintf("worker-%d", i+1), manager, logger, nil)
			w.Start(ctx)
			manager.RegisterWorker(w.ID, 1)
		}
	}

	if *demoMode {
		result, err := demo.RunWithConfig(manager, demo.Config{
			Jobs:    *jobsCount,
			Workers: *workers,
			Timeout: 5 * time.Second,
			Logger:  logger,
		})
		if err != nil {
			logger.Error("demo failed", "error", err)
			os.Exit(1)
		}
		logger.Info("demo completed", "jobs", result.TotalJobs, "success", result.Success, "failed", result.Failed, "latency_ms", result.AverageLatency.Milliseconds(), "throughput_per_sec", result.ThroughputPerSecond)
		if !*serverMode {
			return
		}
	}

	<-ctx.Done()
	logger.Info("goflow shutdown complete")
}

func newLogger(level string) *slog.Logger {
	var levelValue slog.Level
	switch strings.ToUpper(level) {
	case "DEBUG":
		levelValue = slog.LevelDebug
	case "WARN", "WARNING":
		levelValue = slog.LevelWarn
	case "ERROR":
		levelValue = slog.LevelError
	default:
		levelValue = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: levelValue}))
}

