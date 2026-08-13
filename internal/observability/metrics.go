package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	JobsSubmitted prometheus.Counter
	JobsSucceeded prometheus.Counter
	JobsFailed    prometheus.Counter
	JobsRetried   prometheus.Counter
	JobLatency    prometheus.Histogram
}

func NewMetrics() *Metrics {
	return &Metrics{
		JobsSubmitted: promauto.NewCounter(prometheus.CounterOpts{
			Name: "goflow_jobs_submitted_total",
			Help: "Total jobs accepted into the scheduler.",
		}),
		JobsSucceeded: promauto.NewCounter(prometheus.CounterOpts{
			Name: "goflow_jobs_succeeded_total",
			Help: "Total jobs completed successfully.",
		}),
		JobsFailed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "goflow_jobs_failed_total",
			Help: "Total jobs that failed and reached dead-letter queue.",
		}),
		JobsRetried: promauto.NewCounter(prometheus.CounterOpts{
			Name: "goflow_jobs_retried_total",
			Help: "Total retry attempts scheduled.",
		}),
		JobLatency: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "goflow_job_latency_seconds",
			Help:    "Histogram of job processing latency in seconds.",
			Buckets: prometheus.DefBuckets,
		}),
	}
}
