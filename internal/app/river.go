package app

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"riverqueue.com/riverui"

	"github.com/ArmanKarapetyanG/error-inspector/internal/auth"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/lifecycle"
)

const riverPath = "/river"

func protectRiverUI(authenticator auth.Authenticator, ui http.Handler) http.Handler {
	return http.NewCrossOriginProtection().Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		session, err := authenticator.Authenticate(r.Context(), r)
		if err != nil {
			status := http.StatusUnauthorized
			if _, ok := errors.AsType[*domain.ForbiddenError](err); ok {
				status = http.StatusForbidden
			}
			http.Error(w, http.StatusText(status), status)

			return
		}
		if !session.CanWrite && r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "access denied", http.StatusForbidden)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		ui.ServeHTTP(w, r)
	}))
}

func riverComponent(
	client *river.Client[pgx.Tx], ui *riverui.Handler, stopProducer func(), timeout time.Duration,
) lifecycle.Component {
	// The lifecycle manager cancels its startup context as soon as Start returns.
	var stopUI context.CancelFunc
	return lifecycle.Component{
		Name: "river",
		Start: func(ctx context.Context) error {
			uiCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			stopStartup := context.AfterFunc(ctx, cancel)
			defer stopStartup()
			if err := ui.Start(uiCtx); err != nil {
				cancel()
				return err
			}
			stopUI = cancel
			if err := client.Start(uiCtx); err != nil {
				cancel()
				return err
			}

			return nil
		},
		Stop: func(ctx context.Context) error {
			defer stopUI()
			drain, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			if err := client.Stop(drain); err != nil {
				stopProducer()
				return errors.Join(err, client.StopAndCancel(context.WithoutCancel(ctx)))
			}

			return nil
		},
	}
}
