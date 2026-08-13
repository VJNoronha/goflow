package jobs

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
)

type Status string

const (
	Queued    Status = "queued"
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Cancelled Status = "cancelled"
	DeadLetter Status = "dead_letter"
)

type Job struct {
	ID          string         `json:"id"`
	Type        string         `json:"type"`
	Payload     map[string]any `json:"payload"`
	Status      Status         `json:"status"`
	Priority    int            `json:"priority"`
	RetryCount  int            `json:"retry_count"`
	MaxRetries  int            `json:"max_retries"`
	Timeout     time.Duration  `json:"timeout"`
	WorkerID    string         `json:"worker_id,omitempty"`
	Error       string         `json:"error,omitempty"`
	CreatedAt   time.Time      `json:"created_at"`
	UpdatedAt   time.Time      `json:"updated_at"`
	StartedAt   time.Time      `json:"started_at,omitempty"`
	FinishedAt  time.Time      `json:"finished_at,omitempty"`
	CancelledAt time.Time      `json:"cancelled_at,omitempty"`
}

type JobRequest struct {
	Type       string         `json:"type"`
	Payload    map[string]any `json:"payload"`
	Priority   int            `json:"priority"`
	MaxRetries int            `json:"max_retries"`
	Timeout    time.Duration  `json:"timeout"`
}

type Store interface {
	Save(Job) error
	Get(string) (Job, error)
	List() ([]Job, error)
	Update(Job) error
}

type InMemoryStore struct {
	mu   sync.RWMutex
	jobs map[string]Job
}

func NewInMemoryStore() *InMemoryStore {
	return &InMemoryStore{jobs: make(map[string]Job)}
}

func (s *InMemoryStore) Save(job Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[job.ID] = job
	return nil
}

func (s *InMemoryStore) Get(id string) (Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, fmt.Errorf("job %s not found", id)
	}
	return job, nil
}

func (s *InMemoryStore) List() ([]Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	jobs := make([]Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		jobs = append(jobs, job)
	}
	sort.Slice(jobs, func(i, j int) bool {
		return jobs[i].CreatedAt.Before(jobs[j].CreatedAt)
	})
	return jobs, nil
}

func (s *InMemoryStore) Update(job Job) error {
	return s.Save(job)
}

type priorityQueueItem struct {
	job   Job
	index int
}

type PriorityQueue struct {
	mu    sync.Mutex
	items []*priorityQueueItem
}

func NewPriorityQueue() *PriorityQueue {
	return &PriorityQueue{}
}

func (pq *PriorityQueue) Len() int {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	return len(pq.items)
}

func (pq *PriorityQueue) Push(job Job) {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	item := &priorityQueueItem{job: job}
	pq.items = append(pq.items, item)
	item.index = len(pq.items) - 1
	pq.fixUp(item.index)
}

func (pq *PriorityQueue) Pop() (Job, error) {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	if len(pq.items) == 0 {
		return Job{}, errors.New("queue is empty")
	}
	root := pq.items[0]
	last := pq.items[len(pq.items)-1]
	pq.items = pq.items[:len(pq.items)-1]
	if len(pq.items) > 0 {
		last.index = 0
		pq.items[0] = last
		pq.fixDown(0)
	}
	return root.job, nil
}

func (pq *PriorityQueue) fixUp(index int) {
	for index > 0 {
		parent := (index - 1) / 2
		if pq.items[parent].job.Priority >= pq.items[index].job.Priority {
			break
		}
		pq.swap(parent, index)
		index = parent
	}
}

func (pq *PriorityQueue) fixDown(index int) {
	for {
		left := 2*index + 1
		right := 2*index + 2
		largest := index
		if left < len(pq.items) && pq.items[left].job.Priority > pq.items[largest].job.Priority {
			largest = left
		}
		if right < len(pq.items) && pq.items[right].job.Priority > pq.items[largest].job.Priority {
			largest = right
		}
		if largest == index {
			break
		}
		pq.swap(index, largest)
		index = largest
	}
}

func (pq *PriorityQueue) swap(i, j int) {
	pq.items[i], pq.items[j] = pq.items[j], pq.items[i]
	pq.items[i].index = i
	pq.items[j].index = j
}

type WorkerInfo struct {
	ID        string    `json:"id"`
	Status    string    `json:"status"`
	LastSeen  time.Time `json:"last_seen"`
	Capacity  int       `json:"capacity"`
	JobCount  int       `json:"job_count"`
}

type Manager struct {
	mu      sync.Mutex
	store   Store
	queue   *PriorityQueue
	workers map[string]WorkerInfo
	dlq     []Job
}

func NewManager(store Store) *Manager {
	if store == nil {
		store = NewInMemoryStore()
	}
	return &Manager{
		store:   store,
		queue:   NewPriorityQueue(),
		workers: make(map[string]WorkerInfo),
	}
}

func (m *Manager) RegisterWorker(id string, capacity int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.workers[id] = WorkerInfo{ID: id, Status: "online", LastSeen: time.Now().UTC(), Capacity: capacity}
}

func (m *Manager) Heartbeat(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if worker, ok := m.workers[id]; ok {
		worker.LastSeen = time.Now().UTC()
		worker.Status = "online"
		m.workers[id] = worker
	}
}

func (m *Manager) Submit(ctx context.Context, req JobRequest) (Job, error) {
	if req.Type == "" {
		return Job{}, errors.New("job type is required")
	}
	if req.MaxRetries <= 0 {
		req.MaxRetries = 3
	}
	if req.Timeout <= 0 {
		req.Timeout = 30 * time.Second
	}
	job := Job{
		ID:         uuid.NewString(),
		Type:       req.Type,
		Payload:    req.Payload,
		Priority:   req.Priority,
		Status:     Queued,
		MaxRetries: req.MaxRetries,
		Timeout:    req.Timeout,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}
	if err := m.store.Save(job); err != nil {
		return Job{}, err
	}
	m.queue.Push(job)
	return job, nil
}

func (m *Manager) NextJob() (Job, bool) {
	job, err := m.queue.Pop()
	if err != nil {
		return Job{}, false
	}
	job.Status = Running
	job.UpdatedAt = time.Now().UTC()
	job.StartedAt = time.Now().UTC()
	if err := m.store.Update(job); err != nil {
		return Job{}, false
	}
	return job, true
}

func (m *Manager) MarkSuccess(jobID, workerID string) error {
	job, err := m.store.Get(jobID)
	if err != nil {
		return err
	}
	if job.Status == Cancelled || job.Status == DeadLetter || job.Status == Succeeded {
		return fmt.Errorf("job %s cannot be marked succeeded in state %s", jobID, job.Status)
	}
	job.Status = Succeeded
	job.WorkerID = workerID
	job.UpdatedAt = time.Now().UTC()
	job.FinishedAt = time.Now().UTC()
	return m.store.Update(job)
}

func (m *Manager) MarkFailed(jobID, workerID, errMsg string) (bool, error) {
	job, err := m.store.Get(jobID)
	if err != nil {
		return false, err
	}
	if job.Status == Cancelled || job.Status == DeadLetter || job.Status == Succeeded {
		return false, fmt.Errorf("job %s cannot be failed in state %s", jobID, job.Status)
	}
	job.Error = errMsg
	job.WorkerID = workerID
	job.UpdatedAt = time.Now().UTC()
	job.FinishedAt = time.Now().UTC()
	if job.RetryCount < job.MaxRetries {
		job.RetryCount++
		job.Status = Queued
		job.UpdatedAt = time.Now().UTC()
		job.StartedAt = time.Time{}
		job.FinishedAt = time.Time{}
		if err := m.store.Update(job); err != nil {
			return false, err
		}
		m.queue.Push(job)
		return true, nil
	}
	job.Status = DeadLetter
	if err := m.store.Update(job); err != nil {
		return false, err
	}
	m.mu.Lock()
	m.dlq = append(m.dlq, job)
	m.mu.Unlock()
	return false, nil
}

func (m *Manager) Cancel(jobID string) error {
	job, err := m.store.Get(jobID)
	if err != nil {
		return err
	}
	if job.Status == Succeeded || job.Status == DeadLetter {
		return fmt.Errorf("job %s cannot be cancelled in terminal state", jobID)
	}
	job.Status = Cancelled
	job.CancelledAt = time.Now().UTC()
	job.UpdatedAt = time.Now().UTC()
	return m.store.Update(job)
}

func (m *Manager) Get(jobID string) (Job, error) {
	return m.store.Get(jobID)
}

func (m *Manager) List() ([]Job, error) {
	return m.store.List()
}

func (m *Manager) Stats() map[string]any {
	jobs, _ := m.store.List()
	stats := map[string]any{
		"total_jobs": len(jobs),
		"queued": 0,
		"running": 0,
		"succeeded": 0,
		"failed": 0,
		"cancelled": 0,
		"dead_letter": 0,
	}
	for _, job := range jobs {
		switch job.Status {
		case Queued:
			stats["queued"] = stats["queued"].(int) + 1
		case Running:
			stats["running"] = stats["running"].(int) + 1
		case Succeeded:
			stats["succeeded"] = stats["succeeded"].(int) + 1
		case Failed:
			stats["failed"] = stats["failed"].(int) + 1
		case Cancelled:
			stats["cancelled"] = stats["cancelled"].(int) + 1
		case DeadLetter:
			stats["dead_letter"] = stats["dead_letter"].(int) + 1
		}
	}
	return stats
}

func RetryDelay(attempt int) time.Duration {
	if attempt <= 0 {
		return 2 * time.Second
	}
	base := 2 * time.Second
	for i := 0; i < attempt; i++ {
		base *= 2
	}
	return base
}
