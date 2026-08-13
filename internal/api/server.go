package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"goflow/internal/jobs"

	"golang.org/x/time/rate"
)

type Server struct {
	manager     *jobs.Manager
	auth        *JWTAuthenticator
	logger      *slog.Logger
	limiters    map[string]*rate.Limiter
	limitersMux sync.Mutex
}

type CreateJobRequest struct {
	Type       string         `json:"type"`
	Payload    map[string]any `json:"payload"`
	Priority   int            `json:"priority"`
	MaxRetries int            `json:"max_retries"`
	TimeoutSec int            `json:"timeout_sec"`
}

type RegisterWorkerRequest struct {
	WorkerID string `json:"worker_id"`
	Capacity int    `json:"capacity"`
}

func NewServer(manager *jobs.Manager, secret string, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		manager:  manager,
		auth:     NewJWTAuthenticator(secret),
		logger:   logger,
		limiters: make(map[string]*rate.Limiter),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/api/v1/jobs", s.handleJobs)
	mux.HandleFunc("/api/v1/jobs/", s.handleJobByID)
	mux.HandleFunc("/api/v1/workers/register", s.handleRegisterWorker)
	return s.withRequestLogging(s.withRateLimit(s.withAuth(mux)))
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "goflow"})
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.createJob(w, r)
	case http.MethodGet:
		s.listJobs(w, r)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handleJobByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
	if path == "" || strings.Contains(path, "/") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid job path"})
		return
	}
	if r.Method == http.MethodGet {
		job, err := s.manager.Get(path)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, job)
		return
	}
	if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel") {
		if err := s.manager.Cancel(path[:len(path)-len("/cancel")]); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "cancelled"})
		return
	}
	writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	var req CreateJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Type == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "type is required"})
		return
	}
	if req.TimeoutSec <= 0 {
		req.TimeoutSec = 30
	}
	job, err := s.manager.Submit(r.Context(), jobs.JobRequest{
		Type:       req.Type,
		Payload:    req.Payload,
		Priority:   req.Priority,
		MaxRetries: req.MaxRetries,
		Timeout:    time.Duration(req.TimeoutSec) * time.Second,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"job": job, "status": "accepted"})
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	jobsList, err := s.manager.List()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobsList, "count": len(jobsList)})
}

func (s *Server) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req RegisterWorkerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.WorkerID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "worker_id is required"})
		return
	}
	if req.Capacity <= 0 {
		req.Capacity = 1
	}
	s.manager.RegisterWorker(req.WorkerID, req.Capacity)
	writeJSON(w, http.StatusOK, map[string]any{"status": "registered", "worker_id": req.WorkerID, "capacity": req.Capacity})
}

func (s *Server) withAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		authorization := r.Header.Get("Authorization")
		if authorization == "" {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "authorization header required"})
			return
		}
		parts := strings.SplitN(authorization, " ", 2)
		if len(parts) != 2 || strings.ToLower(parts[0]) != "bearer" {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid authorization scheme"})
			return
		}
		claims, err := s.auth.ValidateToken(parts[1])
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
			return
		}
		if claims.Subject == "" {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid subject"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withRateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.RemoteAddr
		if key == "" {
			key = "unknown"
		}
		s.limitersMux.Lock()
		limiter, ok := s.limiters[key]
		if !ok {
			limiter = rate.NewLimiter(rate.Every(time.Second), 20)
			s.limiters[key] = limiter
		}
		s.limitersMux.Unlock()
		if !limiter.Allow() {
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "rate limit exceeded"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withRequestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.logger.Info("http request started", "method", r.Method, "path", r.URL.Path, "remote_addr", r.RemoteAddr)
		statusWriter := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(statusWriter, r)
		s.logger.Info("http request completed", "method", r.Method, "path", r.URL.Path, "status", statusWriter.statusCode, "duration_ms", time.Since(start).Milliseconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (r *statusRecorder) WriteHeader(statusCode int) {
	r.statusCode = statusCode
	r.ResponseWriter.WriteHeader(statusCode)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func parseInt64(s string) (int64, error) {
	value, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, errors.New("invalid integer value")
	}
	return value, nil
}

func (s *Server) pathID(r *http.Request) string {
	return strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
}

func (s *Server) authorize(r *http.Request) error {
	if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		return errors.New("missing bearer token")
	}
	return nil
}

func (s *Server) formatJobPath(id string) string {
	return fmt.Sprintf("/api/v1/jobs/%s", id)
}
