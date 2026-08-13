package worker

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"goflow/internal/jobs"
)

type Processor func(context.Context, jobs.Job) error

type Worker struct {
	ID       string
	Logger   *slog.Logger
	Manager  *jobs.Manager
	Processor Processor
	Stop     chan struct{}
}

func New(id string, manager *jobs.Manager, logger *slog.Logger, processor Processor) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	if processor == nil {
		processor = defaultProcessor
	}
	return &Worker{
		ID:       id,
		Logger:   logger,
		Manager:  manager,
		Processor: processor,
		Stop:     make(chan struct{}),
	}
}

func (w *Worker) Start(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				w.Logger.Info("worker stopping", "worker_id", w.ID)
				return
			case <-w.Stop:
				w.Logger.Info("worker stopped", "worker_id", w.ID)
				return
			default:
			}

			job, ok := w.Manager.NextJob()
			if !ok {
				time.Sleep(250 * time.Millisecond)
				continue
			}

			if err := w.process(job, ctx); err != nil {
				w.Logger.Error("job failed", "worker_id", w.ID, "job_id", job.ID, "error", err)
			}
		}
	}()
}

func (w *Worker) process(job jobs.Job, parent context.Context) error {
	job.WorkerID = w.ID
	w.Logger.Info("executing job", "worker_id", w.ID, "job_id", job.ID, "type", job.Type, "priority", job.Priority)
	ctx, cancel := context.WithTimeout(parent, job.Timeout)
	defer cancel()

	if err := w.Processor(ctx, job); err != nil {
		retired, retryErr := w.Manager.MarkFailed(job.ID, w.ID, err.Error())
		if retryErr != nil {
			return retryErr
		}
		if retired {
			delay := jobs.RetryDelay(job.RetryCount)
			w.Logger.Warn("job scheduled for retry", "job_id", job.ID, "retry_count", job.RetryCount, "delay", delay)
			time.Sleep(delay)
		}
		return err
	}
	return w.Manager.MarkSuccess(job.ID, w.ID)
}

func defaultProcessor(ctx context.Context, job jobs.Job) error {
	select {
	case <-ctx.Done():
		return fmt.Errorf("job %s timed out", job.ID)
	case <-time.After(time.Duration(rand.Intn(300)+150) * time.Millisecond):
		if job.Type == "retries" && rand.Intn(4) == 0 {
			return fmt.Errorf("simulated transient failure for %s", job.ID)
		}
		return nil
	}
}
