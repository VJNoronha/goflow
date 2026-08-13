package jobs

import (
	"testing"
	"time"
)

func TestSQLiteStoreRoundTrip(t *testing.T) {
	store, err := NewSQLiteStore(t.TempDir() + "/goflow.db")
	if err != nil {
		t.Fatalf("new sqlite store: %v", err)
	}
	defer store.Close()

	job := Job{
		ID:          "sqlite-job-1",
		Type:        "email",
		Payload:     map[string]any{"user": "alice", "count": 2},
		Status:      Queued,
		Priority:    9,
		RetryCount:  1,
		MaxRetries:  5,
		Timeout:     20 * time.Second,
		WorkerID:    "worker-7",
		Error:       "transient",
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
		StartedAt:   time.Now().UTC(),
		FinishedAt:  time.Now().UTC(),
		CancelledAt: time.Time{},
	}
	if err := store.Save(job); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := store.Get(job.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Type != job.Type {
		t.Fatalf("type mismatch: got %q want %q", got.Type, job.Type)
	}
	if got.Payload["user"] != "alice" {
		t.Fatalf("payload user = %v, want alice", got.Payload["user"])
	}
	if got.Status != Queued {
		t.Fatalf("status = %q, want %q", got.Status, Queued)
	}
	if got.MaxRetries != 5 {
		t.Fatalf("max retries = %d, want 5", got.MaxRetries)
	}
}
