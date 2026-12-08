package service

//go:generate go -C ../../tools tool moq -rm -out "$PWD/recovery_mock_test.go" -fmt goimports "$PWD" recoveryRepository transformerValidator

import (
	"context"
	"fmt"
	"strings"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

type recoveryRepository interface {
	CreateTask(ctx context.Context, task domain.AsyncTask) error
	FindTaskByID(ctx context.Context, id string) (domain.AsyncTask, error)
	CreateBulkJob(ctx context.Context, job domain.BulkJob) error
	FindBulkJobByID(ctx context.Context, id string) (domain.BulkJob, error)
	UpdateStatus(ctx context.Context, recordID string, status domain.Status, actor string) error
}

type transformerValidator interface {
	Validate(transformer domain.Transformer) error
}

// Recovery accepts operator actions and exposes their progress.
type Recovery struct {
	repository  recoveryRepository
	transformer transformerValidator
}

type RecordAction struct {
	RecordID    string
	Type        domain.TaskType
	Actor       string
	Transformer domain.Transformer
}

type BulkAction struct {
	Filter      domain.RecordFilter
	Type        domain.TaskType
	Actor       string
	Transformer domain.Transformer
}

func NewRecovery(repository recoveryRepository, transformer transformerValidator) *Recovery {
	return &Recovery{repository: repository, transformer: transformer}
}

func (s *Recovery) StartTask(ctx context.Context, action RecordAction) (string, error) {
	expressions, err := s.prepareAction(action.Type, action.Transformer)
	if err != nil {
		return "", err
	}
	task := domain.AsyncTask{
		ID:          newID(),
		RecordID:    action.RecordID,
		Type:        action.Type,
		Actor:       action.Actor,
		Status:      domain.TaskStatusPending,
		Transformer: expressions,
	}
	if err = s.repository.CreateTask(ctx, task); err != nil {
		return "", fmt.Errorf("create task: %w", err)
	}

	return task.ID, nil
}

func (s *Recovery) StartBulk(ctx context.Context, action BulkAction) (string, error) {
	expressions, err := s.prepareAction(action.Type, action.Transformer)
	if err != nil {
		return "", err
	}
	job := domain.BulkJob{
		ID:          newID(),
		Filter:      action.Filter,
		Type:        action.Type,
		Actor:       action.Actor,
		Status:      domain.TaskStatusPending,
		Transformer: expressions,
	}
	if err = s.repository.CreateBulkJob(ctx, job); err != nil {
		return "", fmt.Errorf("create bulk job: %w", err)
	}

	return job.ID, nil
}

func (s *Recovery) prepareAction(kind domain.TaskType, expressions domain.Transformer) (domain.Transformer, error) {
	switch kind {
	case domain.TaskTypeProcessOK:
		return domain.Transformer{}, nil
	case domain.TaskTypeResend:
		expressions.Payload = strings.TrimSpace(expressions.Payload)
		expressions.Headers = strings.TrimSpace(expressions.Headers)
		if err := s.transformer.Validate(expressions); err != nil {
			return domain.Transformer{}, err
		}

		return expressions, nil
	default:
		return domain.Transformer{}, &domain.ValidationError{Message: "unsupported task type"}
	}
}

func (s *Recovery) RevertProcessed(ctx context.Context, id, actor string) error {
	if err := s.repository.UpdateStatus(ctx, id, domain.StatusPending, actor); err != nil {
		return fmt.Errorf("update record status: %w", err)
	}

	return nil
}

func (s *Recovery) GetTask(ctx context.Context, id string) (domain.AsyncTask, error) {
	task, err := s.repository.FindTaskByID(ctx, id)
	if err != nil {
		return domain.AsyncTask{}, fmt.Errorf("find task: %w", err)
	}

	return task, nil
}

func (s *Recovery) GetBulkJob(ctx context.Context, id string) (domain.BulkJob, error) {
	job, err := s.repository.FindBulkJobByID(ctx, id)
	if err != nil {
		return domain.BulkJob{}, fmt.Errorf("find bulk job: %w", err)
	}

	return job, nil
}
