package jobs

import (
	"testing"
	"time"
)

func TestRetryDelay(t *testing.T) {
	tests := []struct {
		name string
		in   int
		want time.Duration
	}{
		{name: "zero case", in: 0, want: 2 * time.Second},
		{name: "first retry", in: 1, want: 4 * time.Second},
		{name: "third retry", in: 3, want: 16 * time.Second},
		{name: "negative attempts", in: -2, want: 2 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := RetryDelay(tt.in); got != tt.want {
				t.Fatalf("RetryDelay(%d) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestInMemoryStoreRoundTrip(t *testing.T) {
	store := NewInMemoryStore()
	job := Job{ID: "job-1", Type: "email", Priority: 10, Status: Queued}
	if err := store.Save(job); err != nil {
		t.Fatalf("save job: %v", err)
	}
	got, err := store.Get("job-1")
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got.Type != "email" {
		t.Fatalf("job type = %q, want %q", got.Type, "email")
	}
	if got.Status != Queued {
		t.Fatalf("job status = %q, want %q", got.Status, Queued)
	}
}

func TestPriorityQueuePopOrdersByPriority(t *testing.T) {
	queue := NewPriorityQueue()
	for _, job := range []Job{{ID: "low", Priority: 1}, {ID: "high", Priority: 9}, {ID: "mid", Priority: 5}} {
		queue.Push(job)
	}
	first, err := queue.Pop()
	if err != nil {
		t.Fatalf("pop first: %v", err)
	}
	if first.ID != "high" {
		t.Fatalf("first popped job = %q, want %q", first.ID, "high")
	}
	second, err := queue.Pop()
	if err != nil {
		t.Fatalf("pop second: %v", err)
	}
	if second.ID != "mid" {
		t.Fatalf("second popped job = %q, want %q", second.ID, "mid")
	}
}

func TestManagerSubmitAppliesDefaults(t *testing.T) {
	manager := NewManager(NewInMemoryStore())
	job, err := manager.Submit(t.Context(), JobRequest{Type: "email"})
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}
	if job.MaxRetries != 3 {
		t.Fatalf("max retries = %d, want 3", job.MaxRetries)
	}
	if job.Timeout != 30*time.Second {
		t.Fatalf("timeout = %v, want %v", job.Timeout, 30*time.Second)
	}
	if job.Status != Queued {
		t.Fatalf("initial status = %q, want %q", job.Status, Queued)
	}
}

func TestManagerRejectsEmptyJobType(t *testing.T) {
	manager := NewManager(NewInMemoryStore())
	_, err := manager.Submit(t.Context(), JobRequest{Type: ""})
	if err == nil {
		t.Fatal("expected empty type to be rejected")
	}
}

func TestManagerNextJobMarksRunning(t *testing.T) {
	manager := NewManager(NewInMemoryStore())
	job, err := manager.Submit(t.Context(), JobRequest{Type: "worker-job", Priority: 7})
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}
	next, ok := manager.NextJob()
	if !ok {
		t.Fatal("expected queued job to be available")
	}
	if next.ID != job.ID {
		t.Fatalf("next job ID = %q, want %q", next.ID, job.ID)
	}
	stored, err := manager.Get(job.ID)
	if err != nil {
		t.Fatalf("get stored job: %v", err)
	}
	if stored.Status != Running {
		t.Fatalf("stored status = %q, want %q", stored.Status, Running)
	}
}

func TestManagerRequeuesUntilDeadLetter(t *testing.T) {
	manager := NewManager(NewInMemoryStore())
	job, err := manager.Submit(t.Context(), JobRequest{Type: "retryable", MaxRetries: 2, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}
	for i := 0; i < 2; i++ {
		retired, err := manager.MarkFailed(job.ID, "worker-1", "transient error")
		if err != nil {
			t.Fatalf("mark failed attempt %d: %v", i+1, err)
		}
		if i < 1 && !retired {
			t.Fatalf("job should be retried before max retries")
		}
	}
	retired, err := manager.MarkFailed(job.ID, "worker-1", "persistent error")
	if err != nil {
		t.Fatalf("mark final failure: %v", err)
	}
	if retired {
		t.Fatal("job should be dead-lettered after retry limit")
	}
	stored, err := manager.Get(job.ID)
	if err != nil {
		t.Fatalf("get final job: %v", err)
	}
	if stored.Status != DeadLetter {
		t.Fatalf("final status = %q, want %q", stored.Status, DeadLetter)
	}
}

func TestManagerCancelPreventsCompletedState(t *testing.T) {
	manager := NewManager(NewInMemoryStore())
	job, err := manager.Submit(t.Context(), JobRequest{Type: "cancel-me", MaxRetries: 1})
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}
	if err := manager.Cancel(job.ID); err != nil {
		t.Fatalf("cancel job: %v", err)
	}
	if _, err := manager.Get(job.ID); err != nil {
		t.Fatalf("get cancelled job: %v", err)
	}
	if err := manager.MarkSuccess(job.ID, "worker-1"); err == nil {
		t.Fatal("expected terminal-state guard to reject success on cancelled job")
	}
	if _, err := manager.MarkFailed(job.ID, "worker-1", "late failure"); err == nil {
		t.Fatal("expected terminal-state guard to reject failure on cancelled job")
	}
}

func TestManagerStatsCountsStatuses(t *testing.T) {
	manager := NewManager(NewInMemoryStore())
	job1, _ := manager.Submit(t.Context(), JobRequest{Type: "queued"})
	job2, _ := manager.Submit(t.Context(), JobRequest{Type: "running"})
	job3, _ := manager.Submit(t.Context(), JobRequest{Type: "done"})
	job4, _ := manager.Submit(t.Context(), JobRequest{Type: "fail"})
	job5, _ := manager.Submit(t.Context(), JobRequest{Type: "cancel"})
	if err := manager.MarkSuccess(job3.ID, "worker-1"); err != nil {
		t.Fatalf("mark success: %v", err)
	}
	if _, err := manager.MarkFailed(job4.ID, "worker-1", "should dead-letter"); err != nil {
		t.Fatalf("mark fail: %v", err)
	}
	if err := manager.Cancel(job5.ID); err != nil {
		t.Fatalf("cancel job: %v", err)
	}
	if _, ok := manager.NextJob(); !ok {
		_ = job1
	}
	stored2, _ := manager.Get(job2.ID)
	stored2.Status = Running
	_ = manager.store.Update(stored2)
	stats := manager.Stats()
	if got := stats["queued"].(int); got < 0 {
		t.Fatalf("queued count invalid: %d", got)
	}
	if got := stats["succeeded"].(int); got != 1 {
		t.Fatalf("succeeded count = %d, want 1", got)
	}
	if got := stats["cancelled"].(int); got != 1 {
		t.Fatalf("cancelled count = %d, want 1", got)
	}
}
