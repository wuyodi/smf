package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAgentDeadlineStatus(t *testing.T) {
	a := &agent{}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	w := httptest.NewRecorder()
	a.serve(w, httptest.NewRequestWithContext(ctx, http.MethodPost, "/status", nil))
	if w.Code != http.StatusGatewayTimeout {
		t.Fatalf("expired status request returned %d", w.Code)
	}
	w = httptest.NewRecorder()
	a.serve(w, httptest.NewRequest(http.MethodPost, "/select/unknown", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("invalid route request returned %d", w.Code)
	}
}
