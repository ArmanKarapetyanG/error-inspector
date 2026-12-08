package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/auth"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

func TestListHistoryActivity(t *testing.T) {
	at := time.Date(2026, 1, 5, 14, 0, 0, 0, time.UTC)
	history := &historyServiceMock{
		ListFunc: func(context.Context, domain.HistoryFilter) (domain.HistoryPage, error) {
			return domain.HistoryPage{
				Items: []domain.HistoryEntry{{
					ID:        "river:42:attempt_error:1",
					Kind:      domain.HistoryKindRiver,
					Actor:     "ana",
					Action:    domain.HistoryActionResend,
					CreatedAt: at,
					UpdatedAt: at,
					Status:    domain.TaskStatusFailed,
					LastError: "broker unavailable",
					River:     &domain.RiverHistoryEvent{JobID: "42", Event: "attempt_error", Attempt: new(1)},
				}},
				NextCursor: "next-page",
			}, nil
		},
	}
	authenticator, err := auth.New(t.Context(), auth.Config{Enabled: new(false)})
	require.NoError(t, err)
	cfg := Config{RequestTimeout: time.Second}
	handler, err := NewHandler(t.Context(), &recordsServiceMock{}, &recoveryServiceMock{}, history,
		authenticator, logx.Noop(), cfg)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/history?kind=activity&actor=ana&action=resend&limit=1", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	require.Equalf(t, http.StatusOK, response.Code, "response body: %s", response.Body.String())
	calls := history.ListCalls()
	require.Len(t, calls, 1)
	require.Equal(t, domain.HistoryFilter{
		Kind: domain.HistoryKindActivity, Actor: "ana", Action: domain.HistoryActionResend, Limit: 1,
	}, calls[0].Filter)
	var page oapi.HistoryPage
	require.NoError(t, json.NewDecoder(response.Body).Decode(&page))
	require.Equal(t, "next-page", page.NextCursor)
	require.Len(t, page.Items, 1)
	entry := page.Items[0]
	require.Equal(t, oapi.River, entry.Kind)
	require.Equal(t, "broker unavailable", entry.LastError)
	require.Equal(t, &oapi.RiverHistoryEvent{JobID: "42", Event: oapi.AttemptError, Attempt: new(1)}, entry.River)
}
