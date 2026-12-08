//nolint:testpackage // Drive the unexported River worker directly to inject a transient producer failure.
package workers

import (
	"context"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/ArmanKarapetyanG/error-inspector/internal/config"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/jobs"
	"github.com/ArmanKarapetyanG/error-inspector/internal/transformer"
)

func TestTaskWorkerRetriesTransientKafkaFailure(t *testing.T) {
	t.Parallel()
	repo := &resendTestRepository{
		record: domain.ErrorRecord{ID: "record", Payload: []byte{0xff}, RetryTopic: "retry"},
		task: domain.AsyncTask{
			ID: "task", RecordID: "record", Type: domain.TaskTypeResend, Status: domain.TaskStatusInProgress,
		},
	}
	sender := &retryingSender{err: kerr.NotEnoughReplicas}
	worker := &taskWorker{
		repository: repo, resender: sender, transformer: transformer.Evaluator{},
		cfg: config.WorkerConfig{RepositoryTimeout: time.Second},
	}
	job := &river.Job[jobs.Task]{JobRow: &rivertype.JobRow{Attempt: 1}, Args: jobs.Task{ID: repo.task.ID}}
	require.ErrorIs(t, worker.Work(t.Context(), job), kerr.NotEnoughReplicas)
	require.Equal(t, domain.TaskStatusInProgress, repo.task.Status)
	require.Equal(t, []domain.ErrorRecord{repo.record}, sender.sent)

	sender.err = nil
	job.Attempt++
	require.NoError(t, worker.Work(t.Context(), job))
	require.Equal(t, domain.TaskStatusDone, repo.task.Status)
	require.Equal(t, domain.StatusResent, repo.completedStatus)
	require.Equal(t, []domain.ErrorRecord{repo.record, repo.record}, sender.sent)
}

type retryingSender struct {
	err  error
	sent []domain.ErrorRecord
}

func (s *retryingSender) Send(_ context.Context, record domain.ErrorRecord) error {
	s.sent = append(s.sent, record)
	return s.err
}

type resendTestRepository struct {
	record          domain.ErrorRecord
	task            domain.AsyncTask
	completedStatus domain.Status
}

func (r *resendTestRepository) ClaimTask(
	_ context.Context, _ string, attempt int, _ *time.Time,
) (domain.AsyncTask, error) {
	r.task.Attempts = attempt
	return r.task, nil
}

func (r *resendTestRepository) FindByID(context.Context, string) (domain.ErrorRecord, error) {
	return r.record, nil
}

func (r *resendTestRepository) CompleteTask(_ context.Context, _ domain.AsyncTask, status domain.Status) error {
	r.task.Status = domain.TaskStatusDone
	r.completedStatus = status

	return nil
}

func (r *resendTestRepository) FailTask(context.Context, domain.AsyncTask, string) error {
	r.task.Status = domain.TaskStatusFailed
	return nil
}
