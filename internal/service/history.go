package service

//go:generate go -C ../../tools tool moq -rm -out "$PWD/history_mock_test.go" -fmt goimports "$PWD" historyRepository

import (
	"cmp"
	"context"
	"encoding/base64"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

type historyRepository interface {
	FindHistory(ctx context.Context, filter domain.HistoryFilter) (domain.HistoryPage, error)
	FindActionActivity(
		ctx context.Context, filter domain.HistoryFilter, cursor *domain.ActivityCursor,
	) ([]domain.HistoryEntry, error)
	FindRiverActivity(
		ctx context.Context, filter domain.HistoryFilter, cursor *domain.ActivityCursor,
	) ([]domain.HistoryEntry, error)
}

type HistoryConfig struct {
	DefaultLimit int
	MaxLimit     int
}

type History struct {
	repository historyRepository
	cfg        HistoryConfig
}

func NewHistory(repository historyRepository, cfg HistoryConfig) *History {
	return &History{repository: repository, cfg: cfg}
}

func (s *History) List(ctx context.Context, filter domain.HistoryFilter) (domain.HistoryPage, error) {
	filter.Actor = strings.TrimSpace(filter.Actor)
	filter.Kind = cmp.Or(filter.Kind, domain.HistoryKindAction)
	filter.Limit = cmp.Or(filter.Limit, s.cfg.DefaultLimit)
	if filter.Limit < 1 || filter.Limit > s.cfg.MaxLimit {
		return domain.HistoryPage{}, &domain.ValidationError{
			Message: fmt.Sprintf("limit must be between 1 and %d", s.cfg.MaxLimit),
		}
	}
	if filter.CreatedFrom != nil && filter.CreatedTo != nil && filter.CreatedFrom.After(*filter.CreatedTo) {
		return domain.HistoryPage{}, &domain.ValidationError{Message: "history start time must not be after end time"}
	}
	if filter.Kind == domain.HistoryKindActivity {
		return s.listActivity(ctx, filter)
	}
	if filter.Before != "" {
		id, err := strconv.ParseInt(filter.Before, 10, 64)
		if err != nil || id < 1 {
			return domain.HistoryPage{}, &domain.ValidationError{Message: "invalid history cursor"}
		}
	}
	page, err := s.repository.FindHistory(ctx, filter)
	if err != nil {
		return domain.HistoryPage{}, fmt.Errorf("find history: %w", err)
	}

	return page, nil
}

// Each source returns at most one page plus one row. The next page uses the
// same boundary for both sources, even if every row in this page came from one.
func (s *History) listActivity(ctx context.Context, filter domain.HistoryFilter) (domain.HistoryPage, error) {
	cursor, err := decodeActivityCursor(filter.Before)
	if err != nil {
		return domain.HistoryPage{}, err
	}
	actions, err := s.repository.FindActionActivity(ctx, filter, &cursor)
	if err != nil {
		return domain.HistoryPage{}, fmt.Errorf("read operator activity: %w", err)
	}
	events, err := s.repository.FindRiverActivity(ctx, filter, &cursor)
	if err != nil {
		return domain.HistoryPage{}, fmt.Errorf("read River activity: %w", err)
	}

	items := slices.Concat(actions, events)
	slices.SortFunc(items, func(a, b domain.HistoryEntry) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}

		return strings.Compare(b.ID, a.ID)
	})
	page := domain.HistoryPage{Items: items}
	if len(items) > filter.Limit {
		page.Items = items[:filter.Limit]
		last := page.Items[len(page.Items)-1]
		key := last.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + last.ID
		page.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(key))
	}

	return page, nil
}

func decodeActivityCursor(value string) (domain.ActivityCursor, error) {
	if value == "" {
		return domain.ActivityCursor{}, nil
	}
	invalid := &domain.ValidationError{Message: "invalid activity cursor"}
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return domain.ActivityCursor{}, invalid
	}
	stamp, id, found := strings.Cut(string(data), "|")
	if !found || id == "" || strings.IndexByte(id, 0) >= 0 || !utf8.ValidString(id) {
		return domain.ActivityCursor{}, invalid
	}
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil || at.IsZero() {
		return domain.ActivityCursor{}, invalid
	}

	return domain.ActivityCursor{At: at, ID: id}, nil
}
