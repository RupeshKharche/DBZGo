// Package health provides HTTP liveness and readiness endpoints.
package health

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

// Server provides /health and /ready endpoints.
type Server struct {
	port  int
	ready atomic.Bool
	srv   *http.Server
}

// New creates a health server (not yet listening).
// Port must be in the range 1-65535; otherwise it defaults to 8082.
func New(port int) *Server {
	if port < 1 || port > 65535 {
		port = 8082
	}
	s := &Server{port: port}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("OK")); err != nil {
			slog.Error("write health response failed", "error", err)
		}
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		if s.ready.Load() {
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write([]byte("READY")); err != nil {
				slog.Error("write ready response failed", "error", err)
			}
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
			if _, err := w.Write([]byte("NOT READY")); err != nil {
				slog.Error("write ready response failed", "error", err)
			}
		}
	})
	s.srv = &http.Server{
		Addr:         fmt.Sprintf(":%d", port),
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}
	return s
}

// SetReady marks the connector as ready.
func (s *Server) SetReady(v bool) { s.ready.Store(v) }

// Start begins listening in a goroutine.
func (s *Server) Start() {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("health server panicked", "recover", r)
			}
		}()
		if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("health server failed", "error", err)
		}
	}()
}

// Shutdown stops the server.
func (s *Server) Shutdown(ctx context.Context) {
	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("health server shutdown failed", "error", err)
	}
}
