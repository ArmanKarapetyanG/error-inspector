package rest

import (
	"cmp"
	"context"
	"net/http"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

type sessionContextKey struct{}

func (h *handler) GetSession(
	ctx context.Context,
	_ oapi.GetSessionRequestObject,
) (oapi.GetSessionResponseObject, error) {
	session := sessionFromContext(ctx)

	return oapi.GetSession200JSONResponse{
		Authenticated: session.Authenticated,
		CanWrite:      session.CanWrite,
		Subject:       session.Subject,
		Username:      session.Username,
		Email:         session.Email,
		DisplayName:   session.DisplayName,
		Settings: oapi.SessionSettings{
			DefaultPageLimit:        h.config.DefaultPageLimit,
			MaxPageLimit:            h.config.MaxPageLimit,
			HistoryPageLimit:        h.config.HistoryPageLimit,
			MaxHistoryPageLimit:     h.config.MaxHistoryPageLimit,
			RequestTimeoutMs:        h.config.ClientRequestTimeout.Milliseconds(),
			PollIntervalMs:          h.config.PollInterval.Milliseconds(),
			MaxPreviousHistoryPages: h.config.MaxPreviousHistoryPages,
		},
	}, nil
}

func (h *handler) authorizeRequest(r *http.Request, session domain.Session) error {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return nil
	}
	if !session.CanWrite {
		return &domain.ForbiddenError{}
	}
	if session.Authenticated && h.crossOrigin.Check(r) != nil {
		return &domain.ForbiddenError{}
	}

	return nil
}

func sessionFromContext(ctx context.Context) domain.Session {
	session, _ := ctx.Value(sessionContextKey{}).(domain.Session)

	return session
}

func actorFromContext(ctx context.Context) string {
	session := sessionFromContext(ctx)
	return cmp.Or(session.Email, session.Username, session.Subject)
}
