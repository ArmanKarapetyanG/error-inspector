package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

func TestHistory_ListActivityPagination(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)
	newAction := domain.HistoryEntry{ID: "8", Kind: domain.HistoryKindAction, CreatedAt: at.Add(time.Minute)}
	tiedAction := domain.HistoryEntry{ID: "7", Kind: domain.HistoryKindAction, CreatedAt: at}
	tiedEvent := domain.HistoryEntry{ID: "river:3:completed:1", Kind: domain.HistoryKindRiver, CreatedAt: at}
	oldEvent := domain.HistoryEntry{
		ID: "river:3:enqueued:0", Kind: domain.HistoryKindRiver, CreatedAt: at.Add(-time.Minute),
	}

	actions := []domain.HistoryEntry{newAction, tiedAction}
	events := []domain.HistoryEntry{tiedEvent, oldEvent}
	repository := &historyRepositoryMock{
		FindActionActivityFunc: func(
			context.Context, domain.HistoryFilter, *domain.ActivityCursor,
		) ([]domain.HistoryEntry, error) {
			return actions, nil
		},
		FindRiverActivityFunc: func(
			context.Context, domain.HistoryFilter, *domain.ActivityCursor,
		) ([]domain.HistoryEntry, error) {
			return events, nil
		},
	}
	history := NewHistory(repository, HistoryConfig{DefaultLimit: 2, MaxLimit: 10})
	filter := domain.HistoryFilter{Kind: domain.HistoryKindActivity}
	first, err := history.List(t.Context(), filter)
	require.NoError(t, err)
	require.Equal(t, []domain.HistoryEntry{newAction, tiedEvent}, first.Items)
	require.NotEmpty(t, first.NextCursor)

	filter.Before = first.NextCursor
	actions = []domain.HistoryEntry{tiedAction}
	events = []domain.HistoryEntry{oldEvent}
	second, err := history.List(t.Context(), filter)
	require.NoError(t, err)
	require.Equal(t, []domain.HistoryEntry{tiedAction, oldEvent}, second.Items)
	require.Empty(t, second.NextCursor)

	actionCalls := repository.FindActionActivityCalls()
	eventCalls := repository.FindRiverActivityCalls()
	require.Len(t, actionCalls, 2)
	require.Len(t, eventCalls, 2)
	require.Equal(t, &domain.ActivityCursor{}, actionCalls[0].Cursor)
	require.Equal(t, actionCalls[0].Cursor, eventCalls[0].Cursor)
	boundary := &domain.ActivityCursor{At: tiedEvent.CreatedAt, ID: tiedEvent.ID}
	require.Equal(t, boundary, actionCalls[1].Cursor)
	require.Equal(t, boundary, eventCalls[1].Cursor)
}
