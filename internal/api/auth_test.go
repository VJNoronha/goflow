package api

import (
	"testing"
	"time"
)

func TestJWTAuthenticator(t *testing.T) {
	secret := "super-secret"
	auth := NewJWTAuthenticator(secret)
	token, err := auth.GenerateToken("worker-1", time.Hour)
	if err != nil {
		t.Fatalf("generate token: %v", err)
	}
	claims, err := auth.ValidateToken(token)
	if err != nil {
		t.Fatalf("validate token: %v", err)
	}
	if claims.Subject != "worker-1" {
		t.Fatalf("subject = %q, want %q", claims.Subject, "worker-1")
	}
}
