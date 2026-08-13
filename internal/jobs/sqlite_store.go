package jobs

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	_ "modernc.org/sqlite"
)

type SQLiteStore struct {
	db *sql.DB
}

func NewSQLiteStore(path string) (*SQLiteStore, error) {
	if path == "" {
		return nil, fmt.Errorf("sqlite path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create sqlite directory: %w", err)
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite database: %w", err)
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite database: %w", err)
	}

	schema := `
	CREATE TABLE IF NOT EXISTS jobs (
		id TEXT PRIMARY KEY,
		type TEXT NOT NULL,
		payload TEXT,
		status TEXT NOT NULL,
		priority INTEGER NOT NULL,
		retry_count INTEGER NOT NULL DEFAULT 0,
		max_retries INTEGER NOT NULL DEFAULT 0,
		timeout_ms INTEGER NOT NULL DEFAULT 0,
		worker_id TEXT,
		error_text TEXT,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		started_at TEXT,
		finished_at TEXT,
		cancelled_at TEXT
	);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("create jobs table: %w", err)
	}

	return &SQLiteStore{db: db}, nil
}

func (s *SQLiteStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *SQLiteStore) Save(job Job) error {
	payload, err := json.Marshal(job.Payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	_, err = s.db.Exec(`
		INSERT INTO jobs (
			id, type, payload, status, priority, retry_count, max_retries, timeout_ms,
			worker_id, error_text, created_at, updated_at, started_at, finished_at, cancelled_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			type = excluded.type,
			payload = excluded.payload,
			status = excluded.status,
			priority = excluded.priority,
			retry_count = excluded.retry_count,
			max_retries = excluded.max_retries,
			timeout_ms = excluded.timeout_ms,
			worker_id = excluded.worker_id,
			error_text = excluded.error_text,
			updated_at = excluded.updated_at,
			started_at = excluded.started_at,
			finished_at = excluded.finished_at,
			cancelled_at = excluded.cancelled_at
	`,
		job.ID,
		job.Type,
		string(payload),
		string(job.Status),
		job.Priority,
		job.RetryCount,
		job.MaxRetries,
		int64(job.Timeout/time.Millisecond),
		job.WorkerID,
		job.Error,
		formatTimestamp(job.CreatedAt),
		formatTimestamp(job.UpdatedAt),
		formatTimestamp(job.StartedAt),
		formatTimestamp(job.FinishedAt),
		formatTimestamp(job.CancelledAt),
	)
	if err != nil {
		return fmt.Errorf("save job: %w", err)
	}
	return nil
}

func (s *SQLiteStore) Get(id string) (Job, error) {
	row := s.db.QueryRow(`
		SELECT id, type, payload, status, priority, retry_count, max_retries, timeout_ms,
			worker_id, error_text, created_at, updated_at, started_at, finished_at, cancelled_at
		FROM jobs WHERE id = ?
	`, id)

	var job Job
	var payloadJSON sql.NullString
	var createdAt, updatedAt, startedAt, finishedAt, cancelledAt sql.NullString
	var timeoutMs int64
	if err := row.Scan(
		&job.ID,
		&job.Type,
		&payloadJSON,
		&job.Status,
		&job.Priority,
		&job.RetryCount,
		&job.MaxRetries,
		&timeoutMs,
		&job.WorkerID,
		&job.Error,
		&createdAt,
		&updatedAt,
		&startedAt,
		&finishedAt,
		&cancelledAt,
	); err != nil {
		return Job{}, fmt.Errorf("fetch job %s: %w", id, err)
	}
	job.Payload = map[string]any{}
	if payloadJSON.Valid && payloadJSON.String != "" {
		if err := json.Unmarshal([]byte(payloadJSON.String), &job.Payload); err != nil {
			return Job{}, fmt.Errorf("unmarshal payload for %s: %w", id, err)
		}
	}
	job.Timeout = time.Duration(timeoutMs) * time.Millisecond
	job.CreatedAt = parseTimestamp(createdAt)
	job.UpdatedAt = parseTimestamp(updatedAt)
	job.StartedAt = parseTimestamp(startedAt)
	job.FinishedAt = parseTimestamp(finishedAt)
	job.CancelledAt = parseTimestamp(cancelledAt)
	return job, nil
}

func (s *SQLiteStore) List() ([]Job, error) {
	rows, err := s.db.Query(`
		SELECT id, type, payload, status, priority, retry_count, max_retries, timeout_ms,
			worker_id, error_text, created_at, updated_at, started_at, finished_at, cancelled_at
		FROM jobs ORDER BY created_at ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	jobs := make([]Job, 0)
	for rows.Next() {
		var job Job
		var payloadJSON sql.NullString
		var createdAt, updatedAt, startedAt, finishedAt, cancelledAt sql.NullString
		var timeoutMs int64
		if err := rows.Scan(
			&job.ID,
			&job.Type,
			&payloadJSON,
			&job.Status,
			&job.Priority,
			&job.RetryCount,
			&job.MaxRetries,
			&timeoutMs,
			&job.WorkerID,
			&job.Error,
			&createdAt,
			&updatedAt,
			&startedAt,
			&finishedAt,
			&cancelledAt,
		); err != nil {
			return nil, fmt.Errorf("scan job row: %w", err)
		}
		job.Payload = map[string]any{}
		if payloadJSON.Valid && payloadJSON.String != "" {
			if err := json.Unmarshal([]byte(payloadJSON.String), &job.Payload); err != nil {
				return nil, fmt.Errorf("unmarshal payload: %w", err)
			}
		}
		job.Timeout = time.Duration(timeoutMs) * time.Millisecond
		job.CreatedAt = parseTimestamp(createdAt)
		job.UpdatedAt = parseTimestamp(updatedAt)
		job.StartedAt = parseTimestamp(startedAt)
		job.FinishedAt = parseTimestamp(finishedAt)
		job.CancelledAt = parseTimestamp(cancelledAt)
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate jobs rows: %w", err)
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].CreatedAt.Before(jobs[j].CreatedAt) })
	return jobs, nil
}

func (s *SQLiteStore) Update(job Job) error {
	return s.Save(job)
}

func formatTimestamp(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func parseTimestamp(value sql.NullString) time.Time {
	if !value.Valid || value.String == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, value.String)
	if err != nil {
		return time.Time{}
	}
	return parsed
}
