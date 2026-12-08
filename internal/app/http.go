package app

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/rest"
	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/lifecycle"
)

func restConfig(cfg *config.AppConfig) rest.Config {
	return rest.Config{
		RequestTimeout:          cfg.HTTP.RequestTimeout,
		MaxRequestBodyBytes:     cfg.HTTP.MaxRequestBodyBytes,
		DefaultPageLimit:        cfg.HTTP.DefaultPageLimit,
		MaxPageLimit:            cfg.HTTP.MaxPageLimit,
		HistoryPageLimit:        cfg.HTTP.HistoryPageLimit,
		MaxHistoryPageLimit:     cfg.HTTP.MaxHistoryPageLimit,
		ClientRequestTimeout:    cfg.HTTP.RequestTimeout + cfg.HTTP.ResponseGracePeriod,
		PollInterval:            cfg.UI.PollInterval,
		MaxPreviousHistoryPages: cfg.UI.MaxPreviousHistoryPages,
	}
}

// HTTPComponent binds the listener during startup, so an occupied port fails
// the process before later components begin work.
func HTTPComponent(name string, server *http.Server, shutdownTimeout time.Duration) lifecycle.Component {
	var listener net.Listener

	return lifecycle.Component{
		Name: name,
		Start: func(ctx context.Context) (err error) {
			listener, err = (&net.ListenConfig{}).Listen(ctx, "tcp", server.Addr)
			return err
		},
		Run: func(context.Context) error {
			if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
				return err
			}

			return nil
		},
		Stop: func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, shutdownTimeout)
			defer cancel()

			return server.Shutdown(ctx)
		},
	}
}

func newHTTPServer(cfg config.HTTPConfig, api, riverUI http.Handler) *http.Server {
	files := http.FileServer(http.Dir(cfg.WebDirectory))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Preserve API canonical-path checks before any ServeMux redirection.
		if r.URL.Path == "/api" || strings.HasPrefix(r.URL.Path, "/api/") {
			api.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == riverPath || strings.HasPrefix(r.URL.Path, riverPath+"/") {
			riverUI.ServeHTTP(w, r)
			return
		}
		if cfg.WebDirectory == "" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

			return
		}
		files.ServeHTTP(w, r)
	})

	return &http.Server{
		Addr:              cfg.Address,
		Handler:           handler,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.RequestTimeout + cfg.ResponseGracePeriod,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
	}
}
