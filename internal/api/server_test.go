package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"goflow/internal/jobs"
)

func TestServerHealthEndpoint(t *testing.T) {
	manager := jobs.NewManager(jobs.NewInMemoryStore())
	server := NewServer(manager, "secret", nil)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	res := httptest.NewRecorder()
	server.Handler().ServeHTTP(res, req)

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusOK)
	}
}

func TestServerCreateJobRequiresAuth(t *testing.T) {
	manager := jobs.NewManager(jobs.NewInMemoryStore())
	server := NewServer(manager, "secret", nil)

	body := bytes.NewBufferString(`{"type":"email","priority":10}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", body)
	res := httptest.NewRecorder()
	server.Handler().ServeHTTP(res, req)

	if res.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusUnauthorized)
	}
}

func TestServerCreateJobAcceptsValidAuth(t *testing.T) {
	manager := jobs.NewManager(jobs.NewInMemoryStore())
	server := NewServer(manager, "secret", nil)
	auth := NewJWTAuthenticator("secret")
	token, err := auth.GenerateToken("worker-1", time.Hour)
	if err != nil {
		t.Fatalf("generate token: %v", err)
	}

	body := bytes.NewBufferString(`{"type":"email","priority":10,"timeout_sec":5}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", body)
	req.Header.Set("Authorization", "Bearer "+token)
	res := httptest.NewRecorder()
	server.Handler().ServeHTTP(res, req)

	if res.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusAccepted)
	}
	var payload map[string]any
	if err := json.Unmarshal(res.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if payload["status"] != "accepted" {
		t.Fatalf("status payload = %v, want accepted", payload["status"])
	}
}

func TestServerCreateJobRejectsEmptyType(t *testing.T) {
	manager := jobs.NewManager(jobs.NewInMemoryStore())
	server := NewServer(manager, "secret", nil)
	auth := NewJWTAuthenticator("secret")
	token, _ := auth.GenerateToken("worker-1", time.Hour)

	body := bytes.NewBufferString(`{"type":""}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", body)
	req.Header.Set("Authorization", "Bearer "+token)
	res := httptest.NewRecorder()
	server.Handler().ServeHTTP(res, req)

	if res.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusBadRequest)
	}
}

func TestServerRegisterWorker(t *testing.T) {
	manager := jobs.NewManager(jobs.NewInMemoryStore())
	server := NewServer(manager, "secret", nil)
	auth := NewJWTAuthenticator("secret")
	token, _ := auth.GenerateToken("worker-1", time.Hour)

	body := bytes.NewBufferString(`{"worker_id":"worker-42","capacity":5}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/workers/register", body)
	req.Header.Set("Authorization", "Bearer "+token)
	res := httptest.NewRecorder()
	server.Handler().ServeHTTP(res, req)

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusOK)
	}
	if _, ok := manager.Stats()["total_jobs"]; !ok {
		// no-op sanity check to ensure manager is wired
	}
}

func TestServerRateLimitExceeded(t *testing.T) {
	manager := jobs.NewManager(jobs.NewInMemoryStore())
	server := NewServer(manager, "secret", nil)
	auth := NewJWTAuthenticator("secret")
	token, _ := auth.GenerateToken("worker-1", time.Hour)

	for i := 0; i < 21; i++ {
		body := bytes.NewBufferString(`{"type":"email"}`)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", body)
		req.Header.Set("Authorization", "Bearer "+token)
		req.RemoteAddr = "10.0.0.1:1234"
		res := httptest.NewRecorder()
		server.Handler().ServeHTTP(res, req)
		if i >= 20 && res.Code != http.StatusTooManyRequests {
			t.Fatalf("request #%d status = %d, want %d", i+1, res.Code, http.StatusTooManyRequests)
		}
	}
}
