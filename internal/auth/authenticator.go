package auth

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

// Authenticator verifies a request identity and resolves its access permissions.
type Authenticator interface {
	Authenticate(context.Context, *http.Request) (domain.Session, error)
}

type keycloak struct {
	verifier    *oidc.IDTokenVerifier
	readGroups  []string
	writeGroups []string
}

type local struct{}

type claims struct {
	Username string   `json:"preferred_username"`
	Email    string   `json:"email"`
	Name     string   `json:"name"`
	Groups   []string `json:"groups"`
}

// New creates a Keycloak verifier, or grants local write access when authentication is disabled.
func New(ctx context.Context, cfg Config) (Authenticator, error) {
	if cfg.Enabled == nil {
		return nil, errors.New("auth.enabled is required")
	}
	if !*cfg.Enabled {
		return &local{}, nil
	}
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("auth config: %w", err)
	}

	client := &http.Client{
		Timeout: cfg.JWKSTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	keySet := oidc.NewRemoteKeySet(oidc.ClientContext(ctx, client), cfg.JWKSURL)

	return &keycloak{
		verifier: oidc.NewVerifier(cfg.Issuer, keySet, &oidc.Config{
			ClientID:             cfg.Audience,
			SupportedSigningAlgs: []string{oidc.RS256},
		}),
		readGroups:  slices.Clone(cfg.ReadGroups),
		writeGroups: slices.Clone(cfg.WriteGroups),
	}, nil
}

func (a *keycloak) Authenticate(ctx context.Context, request *http.Request) (domain.Session, error) {
	values := request.Header.Values("Authorization")
	if len(values) != 1 {
		return domain.Session{}, &domain.UnauthenticatedError{}
	}
	parts := strings.Fields(values[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return domain.Session{}, &domain.UnauthenticatedError{}
	}
	token, err := a.verifier.Verify(ctx, parts[1])
	if err != nil {
		if ctx.Err() != nil {
			return domain.Session{}, fmt.Errorf("authenticate: %w", ctx.Err())
		}

		return domain.Session{}, &domain.UnauthenticatedError{Cause: err}
	}
	if token.Subject == "" {
		return domain.Session{}, &domain.UnauthenticatedError{}
	}

	var identity claims
	if err = token.Claims(&identity); err != nil {
		return domain.Session{}, &domain.UnauthenticatedError{Cause: err}
	}
	canWrite := lo.Some(a.writeGroups, identity.Groups)
	if !canWrite && !lo.Some(a.readGroups, identity.Groups) {
		return domain.Session{}, &domain.ForbiddenError{}
	}

	return domain.Session{
		Authenticated: true,
		CanWrite:      canWrite,
		Subject:       token.Subject,
		Username:      identity.Username,
		Email:         identity.Email,
		DisplayName:   cmp.Or(identity.Name, identity.Username, identity.Email, token.Subject),
	}, nil
}

func (a *local) Authenticate(context.Context, *http.Request) (domain.Session, error) {
	return domain.Session{
		CanWrite:    true,
		Username:    "local",
		DisplayName: "Local access",
	}, nil
}
