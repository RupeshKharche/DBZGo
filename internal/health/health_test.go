package health

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealth_Endpoints(t *testing.T) {
	s := New(0)
	// /health always OK.
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()
	s.srv.Handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Errorf("/health status = %d, want 200", rr.Code)
	}

	// /ready before SetReady -> 503.
	req2 := httptest.NewRequest(http.MethodGet, "/ready", nil)
	rr2 := httptest.NewRecorder()
	s.srv.Handler.ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusServiceUnavailable {
		t.Errorf("/ready (not ready) status = %d, want 503", rr2.Code)
	}

	s.SetReady(true)
	rr3 := httptest.NewRecorder()
	s.srv.Handler.ServeHTTP(rr3, req2)
	if rr3.Code != http.StatusOK {
		t.Errorf("/ready (ready) status = %d, want 200", rr3.Code)
	}
}
