package rest

import (
	"context"
	"net/http"
	"time"

	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

const recordsPath = "/api/records"

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	method := r.Method
	ctx, cancel := context.WithTimeout(r.Context(), h.config.RequestTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	response := &responseWriter{
		ResponseWriter: w,
		status:         http.StatusOK,
		isHead:         method == http.MethodHead,
	}
	response.Header().Set("X-Content-Type-Options", "nosniff")
	response.Header().Set("Cache-Control", "no-store")
	r.Body = http.MaxBytesReader(response, r.Body, h.config.MaxRequestBodyBytes)
	// HEAD has GET semantics in ServeMux; validate it against the same operation.
	if response.isHead {
		r.Method = http.MethodGet
	}
	h.serveRequest(response, r)

	h.logger.InfoCtx(
		ctx,
		"http request",
		logx.String("method", method),
		logx.String("path", r.URL.Path),
		logx.Int("status", response.status),
		logx.Duration("duration", time.Since(started)),
	)
}

func (h *handler) serveRequest(w http.ResponseWriter, r *http.Request) {
	if err := validateRequest(r, h.config.MaxRequestBodyBytes); err != nil {
		h.writeError(w, r, err)
		return
	}
	session, err := h.authenticator.Authenticate(r.Context(), r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	if err = h.authorizeRequest(r, session); err != nil {
		h.writeError(w, r, err)
		return
	}
	r = r.WithContext(context.WithValue(r.Context(), sessionContextKey{}, session))
	if _, pattern := h.mux.Handler(r); pattern == "" {
		h.fallbackMux.ServeHTTP(w, r)
		return
	}
	h.mux.ServeHTTP(w, r)
}

// OAPI binds and validates values. Reject ambiguous query syntax before its
// validator can normalize defaults or ignore undeclared parameters.
func (h *handler) validateFilterQuery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isFilterRoute := r.URL.Path == recordsPath || r.URL.Path == "/api/records/summary"
		if r.Method != http.MethodGet || !isFilterRoute {
			next.ServeHTTP(w, r)
			return
		}
		if err := validateQuery(r.URL.RawQuery, r.URL.Path == recordsPath); err != nil {
			h.writeError(w, r, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}
