package workers

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/riverqueue/river"

	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
)

type Resender interface {
	Send(context.Context, domain.ErrorRecord) error
}

type Transformer interface {
	Apply(context.Context, domain.ErrorRecord, domain.Transformer) (domain.ErrorRecord, error)
}

type taskRepository interface {
	FindByID(context.Context, string) (domain.ErrorRecord, error)
	ClaimTask(context.Context, string, int, *time.Time) (domain.AsyncTask, error)
	CompleteTask(context.Context, domain.AsyncTask, domain.Status) error
	FailTask(context.Context, domain.AsyncTask, string) error
}

type taskWorker struct {
	river.WorkerDefaults[jobs.Task]
	repository  taskRepository
	resender    Resender
	transformer Transformer
	cfg         config.WorkerConfig
}

func (w *taskWorker) Work(ctx context.Context, job *river.Job[jobs.Task]) error {
	task, err := w.repository.ClaimTask(ctx, job.Args.ID, job.Attempt, job.AttemptedAt)
	if _, ok := errors.AsType[*domain.TaskConflictError](err); ok {
		return river.JobCancel(err)
	}
	if err != nil {
		return err
	}
	// River may redeliver after the business transaction committed and before it recorded completion.
	switch task.Status {
	case domain.TaskStatusDone:
		return nil
	case domain.TaskStatusFailed:
		return river.JobCancel(errors.New(task.LastError))
	case domain.TaskStatusInProgress:
		return w.attemptTask(ctx, task)
	case domain.TaskStatusPending:
		// A rescue may have released this attempt before the worker read it.
	}

	return errors.New("task attempt is no longer running")
}

func (w *taskWorker) NextRetry(job *river.Job[jobs.Task]) time.Time {
	delay := w.cfg.RetryDelay
	for attempt := 1; attempt < job.Attempt && delay < w.cfg.MaxRetryDelay; attempt++ {
		delay += min(delay, w.cfg.MaxRetryDelay-delay)
	}

	return time.Now().Add(delay)
}

func (w *taskWorker) attemptTask(ctx context.Context, task domain.AsyncTask) error {
	status, err := w.executeAction(ctx, task)
	// An acknowledged Kafka send may return after its soft deadline.
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.RepositoryTimeout)
	defer cancel()
	if err == nil {
		return w.repository.CompleteTask(finishCtx, task, status)
	}

	message, terminal := permanentFailure(err)
	if !terminal {
		return err
	}
	if err = w.repository.FailTask(finishCtx, task, message); err != nil {
		return err
	}

	return river.JobCancel(errors.New(message))
}

// River retries infrastructure errors, including a temporary failure reading PostgreSQL.
func permanentFailure(err error) (string, bool) {
	if validation, ok := errors.AsType[*domain.ValidationError](err); ok {
		return validation.Message, true
	}
	if _, ok := errors.AsType[*domain.NotFoundError](err); ok {
		return "record not found", true
	}

	return "", false
}

func (w *taskWorker) executeAction(ctx context.Context, task domain.AsyncTask) (domain.Status, error) {
	switch task.Type {
	case domain.TaskTypeResend:
		if err := w.resendRecord(ctx, task); err != nil {
			return "", err
		}

		return domain.StatusResent, nil
	case domain.TaskTypeProcessOK:
		return domain.StatusProcessed, nil
	default:
		return "", &domain.ValidationError{Message: "unsupported task type"}
	}
}

func (w *taskWorker) resendRecord(ctx context.Context, task domain.AsyncTask) error {
	recordCtx, cancel := context.WithTimeout(ctx, w.cfg.RepositoryTimeout)
	record, err := w.repository.FindByID(recordCtx, task.RecordID)
	cancel()
	if err != nil {
		return fmt.Errorf("find async task record: %w", err)
	}
	record, err = w.transformer.Apply(ctx, record, task.Transformer)
	if err != nil {
		return fmt.Errorf("transform async task record: %w", err)
	}
	if err = w.resender.Send(ctx, record); err != nil {
		return fmt.Errorf("resend async task record: %w", err)
	}

	return nil
}
