package demo

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"goflow/internal/jobs"
)

type Result struct {
	TotalJobs           int
	Success             int
	Failed              int
	AverageLatency      time.Duration
	ThroughputPerSecond float64
}

type Config struct {
	Jobs      int
	Workers   int
	Timeout   time.Duration
	Logger    *slog.Logger
	RetryRate int
}

func Run(manager *jobs.Manager, totalJobs, workerCount int, logger *slog.Logger) (*Result, error) {
	return RunWithConfig(manager, Config{
		Jobs:    totalJobs,
		Workers: workerCount,
		Timeout: 5 * time.Second,
		Logger:  logger,
	})
}

func RunWithConfig(manager *jobs.Manager, cfg Config) (*Result, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if manager == nil {
		return nil, fmt.Errorf("nil manager")
	}
	if cfg.Jobs <= 0 {
		cfg.Jobs = 1
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.RetryRate <= 0 {
		cfg.RetryRate = 11
	}

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < cfg.Jobs; i++ {
		jobType := "batch"
		if i%cfg.RetryRate == 0 {
			jobType = "retries"
		}
		wg.Add(1)
		go func(i int, jobType string) {
			defer wg.Done()
			_, err := manager.Submit(context.Background(), jobs.JobRequest{
				Type:       jobType,
				Payload:    map[string]any{"index": i, "kind": jobType},
				Priority:   i % 7,
				MaxRetries: 4,
				Timeout:    cfg.Timeout,
			})
			if err != nil {
				cfg.Logger.Error("submit job failed", "index", i, "error", err)
			}
		}(i, jobType)
	}
	wg.Wait()
	cfg.Logger.Info("jobs submitted", "count", cfg.Jobs, "worker_count", cfg.Workers, "elapsed_ms", time.Since(start).Milliseconds())

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		stats := manager.Stats()
		if stats["queued"] == 0 && stats["running"] == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	jobsList, err := manager.List()
	if err != nil {
		return nil, err
	}
	result := &Result{TotalJobs: cfg.Jobs}
	for _, job := range jobsList {
		if job.Status == jobs.Succeeded {
			result.Success++
		}
		if job.Status == jobs.DeadLetter {
			result.Failed++
		}
	}
	if len(jobsList) > 0 {
		result.AverageLatency = time.Duration(float64(time.Since(start)) / float64(len(jobsList)))
	}
	if cfg.Workers > 0 {
		result.ThroughputPerSecond = float64(cfg.Jobs) / time.Since(start).Seconds()
	}
	cfg.Logger.Info("demo summary", "total_jobs", result.TotalJobs, "success", result.Success, "failed", result.Failed, "throughput_per_sec", result.ThroughputPerSecond)
	return result, nil
}
