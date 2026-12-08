// Package diag serves liveness, readiness and Prometheus metrics on a side port.
package diag

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Config selects the diagnostics listener.
type Config struct {
	Port int `yaml:"port" env:"PORT"`
}

// Check reports whether a dependency is usable.
type Check func(context.Context) error

// Server exposes /live, /ready and /metrics.
type Server struct {
	mu      sync.RWMutex
	checks  map[string]Check
	timeout time.Duration
	port    int
}

// NewServer creates a diagnostics server whose readiness checks share one deadline.
func NewServer(cfg Config, checkTimeout time.Duration) *Server {
	return &Server{checks: map[string]Check{}, timeout: checkTimeout, port: cfg.Port}
}

// RegisterReady adds a named readiness check.
func (s *Server) RegisterReady(name string, check Check) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks[name] = check
}

// HTTP returns the server to hand to the process lifecycle.
func (s *Server) HTTP() *http.Server {
	const headerTimeout = 5 * time.Second

	mux := http.NewServeMux()
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /ready", s.ready)
	mux.Handle("GET /metrics", promhttp.Handler())

	return &http.Server{
		Addr:              fmt.Sprintf(":%d", s.port),
		Handler:           mux,
		ReadHeaderTimeout: headerTimeout,
	}
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for name, check := range s.checks {
		if err := check(ctx); err != nil {
			http.Error(w, fmt.Sprintf("%s: %v", name, err), http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}
