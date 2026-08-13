# GoFlow

GoFlow is a lightweight distributed job orchestration platform written in Go. It combines queue-based scheduling, retry/backoff semantics, worker registration, and a demo runner that can submit large batches across a configurable number of workers.



## Highlights

- REST API with JWT auth and per-client rate limiting
- Priority-based in-memory job queue
- Retry with exponential backoff
- Dead-letter handling and cancellation support
- Worker heartbeat registration and discovery
- Prometheus metrics and OTEL tracing hooks
- Structured JSON logging
- Docker and Kubernetes deployment scaffolding
- Demo runner for large-scale batching and throughput validation
- CLI configuration for workers and jobs

## Architecture

- API layer: REST endpoints for job submission, listing, cancellation, and worker registration
- Scheduler: in-process queue manager with priority ordering
- Workers: goroutine-based executors that consume and process jobs
- Storage: in-memory `Store` implementation; ready for Postgres/Redis-backed expansion
- Metrics: Prometheus counters/histograms; Grafana dashboard examples


