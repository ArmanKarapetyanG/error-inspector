package service

//go:generate go -C ../../tools tool moq -rm -out "$PWD/records_mock_test.go" -fmt goimports "$PWD" recordRepository

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

type recordRepository interface {
	Save(ctx context.Context, record domain.ErrorRecord) error
	ListRecords(ctx context.Context, filter domain.ListFilter) ([]domain.ErrorRecord, int64, error)
	SummarizeRecords(ctx context.Context, filter domain.RecordFilter) (domain.RecordSummary, error)
	FindServiceNames(ctx context.Context) ([]string, error)
}

// Records ingests DLQ messages and serves the searchable record catalog.
type Records struct {
	repository recordRepository
}

type RecordPage struct {
	Records []domain.ErrorRecord
	Total   int64
}

func NewRecords(repository recordRepository) *Records {
	return &Records{repository: repository}
}

func (s *Records) HandleNewError(ctx context.Context, record domain.ErrorRecord) error {
	if record.ID == "" {
		record.ID = newID()
	}
	if y := record.CreatedAt.Year(); record.CreatedAt.IsZero() || y < 1 || y > 9999 {
		record.CreatedAt = time.Now().UTC()
	}
	record.Status = domain.StatusPending
	if err := s.repository.Save(ctx, record); err != nil {
		return fmt.Errorf("save record: %w", err)
	}

	return nil
}

func (s *Records) List(ctx context.Context, filter domain.ListFilter) (RecordPage, error) {
	records, total, err := s.repository.ListRecords(ctx, filter)
	if err != nil {
		return RecordPage{}, fmt.Errorf("find records: %w", err)
	}

	return RecordPage{Records: records, Total: total}, nil
}

func (s *Records) Summary(ctx context.Context, filter domain.RecordFilter) (domain.RecordSummary, error) {
	summary, err := s.repository.SummarizeRecords(ctx, filter)
	if err != nil {
		return domain.RecordSummary{}, fmt.Errorf("summarize records: %w", err)
	}

	return summary, nil
}

func (s *Records) ServiceNames(ctx context.Context) ([]string, error) {
	names, err := s.repository.FindServiceNames(ctx)
	if err != nil {
		return nil, fmt.Errorf("find service names: %w", err)
	}

	return names, nil
}

func newID() string {
	var id [16]byte
	_, _ = rand.Read(id[:]) // crypto/rand.Read always fills the buffer.

	return hex.EncodeToString(id[:])
}
