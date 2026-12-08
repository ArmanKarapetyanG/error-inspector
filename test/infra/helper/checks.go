//go:build integration

package helper

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/test/infra/suitex"
	assertx "github.com/ArmanKarapetyanG/error-inspector/test/infra/utils"
)

// TaskExpected describes a completed action requested for one record.
type TaskExpected struct {
	RecordID    string
	Type        domain.TaskType
	Status      domain.TaskStatus
	LastError   string
	Transformer *oapi.Transformer
}

// BulkJobExpected describes the committed outcome of a filtered action.
type BulkJobExpected struct {
	Type           domain.TaskType
	MatchedCount   int64
	ScheduledCount int64
	ProcessedCount int64
}

type recordRow struct {
	ID        string `db:"id"`
	Topic     string `db:"topic_name"`
	DLQTopic  string `db:"dlq_topic"`
	Partition int    `db:"partition"`
	Offset    int64  `db:"offset_num"`
	Payload   []byte `db:"raw_payload"`

	Key          []byte        `db:"message_key"`
	Headers      []byte        `db:"headers"`
	SourceGroup  string        `db:"source_group"`
	RetryTopic   string        `db:"retry_topic"`
	ServiceName  string        `db:"service_name"`
	ErrorDetails string        `db:"error_details"`
	Status       domain.Status `db:"status"`
	CreatedAt    time.Time     `db:"created_at"`
}

type taskRow struct {
	ID                string            `db:"id"`
	Actor             string            `db:"actor"`
	RecordID          string            `db:"record_id"`
	JobID             *string           `db:"bulk_job_id"`
	Type              domain.TaskType   `db:"type"`
	Status            domain.TaskStatus `db:"status"`
	PayloadExpression string            `db:"payload_expression"`
	HeadersExpression string            `db:"headers_expression"`
	CreatedAt         time.Time         `db:"created_at"`
	UpdatedAt         time.Time         `db:"updated_at"`
	NextAttemptAt     time.Time         `db:"next_attempt_at"`
	Attempts          int               `db:"attempts"`
	LastError         string            `db:"last_error"`
}

type bulkJobRow struct {
	Actor          string            `db:"actor"`
	Type           domain.TaskType   `db:"type"`
	Status         domain.TaskStatus `db:"status"`
	MatchedCount   int64             `db:"matched_count"`
	ScheduledCount int64             `db:"scheduled_count"`
	ProcessedCount int64             `db:"processed_count"`
	FailedCount    int64             `db:"failed_count"`
	SkippedCount   int64             `db:"skipped_count"`
	PendingCount   int64             `db:"pending_count"`
	ScanComplete   bool              `db:"scan_complete"`
	LastError      string            `db:"last_error"`
	CreatedAt      time.Time         `db:"created_at"`
	UpdatedAt      time.Time         `db:"updated_at"`
}

// CheckRecords verifies the matching records without normalizing their raw data.
func (b *DLQBatch) CheckRecords(ctx context.Context, status domain.Status) {
	b.s.Helper()
	for _, message := range b.Matching {
		b.checkRecord(ctx, message, status)
	}
}

// CheckExcludedRecordsUnchanged verifies that the filter left controls untouched.
func (b *DLQBatch) CheckExcludedRecordsUnchanged(ctx context.Context) {
	b.s.Helper()
	for _, message := range b.Excluded {
		b.checkRecord(ctx, message, domain.StatusPending)
	}
	const query = `
	SELECT
		(
			SELECT COUNT(*)
			FROM async_tasks
			WHERE record_id = ANY($1::text[])
		) + (
			SELECT COUNT(*)
			FROM dlq_history
			WHERE record_id = ANY($1::text[])
		);
`
	var count int
	require.NoError(b.s, b.s.DB.QueryRow(ctx, query, messageIDs(b.Excluded)).Scan(&count))
	assert.Zero(b.s, count, "excluded records must have no tasks or history")
}

// CheckTask waits for the worker and checks the persisted result.
func (b *DLQBatch) CheckTask(ctx context.Context, taskID string, expected TaskExpected) {
	b.s.Helper()
	var row taskRow
	defer func() {
		if b.s.Failed() {
			b.s.Logf(
				"last task state: id=%s status=%s attempts=%d last_error=%q",
				taskID,
				row.Status,
				row.Attempts,
				row.LastError,
			)
		}
	}()
	b.s.Eventually(ctx, func() bool {
		const findTask = `
		SELECT *
		FROM async_tasks
		WHERE id = $1;
`
		row = suitex.One[taskRow](ctx, b.s, b.s.DB, findTask, taskID)

		return row.Status == domain.TaskStatusDone || row.Status == domain.TaskStatusFailed
	}, "task did not finish: "+taskID)
	expressions := lo.FromPtr(expected.Transformer)
	b.checkTask(row, taskRow{
		PayloadExpression: lo.FromPtr(expressions.Payload),
		HeadersExpression: lo.FromPtr(expressions.Headers),
		ID:                taskID,
		Actor:             b.Actor,
		RecordID:          expected.RecordID,
		Type:              expected.Type,
		Status:            expected.Status,
		LastError:         expected.LastError,
	})

	var response oapi.AsyncTask
	b.request(
		ctx,
		http.MethodGet,
		"/api/tasks/"+taskID,
		nil,
		&response,
		http.StatusOK,
	)
	assertx.Equal(b.s, oapi.AsyncTask{
		ID:            taskID,
		RecordID:      expected.RecordID,
		Type:          oapi.TaskType(expected.Type),
		Status:        oapi.TaskStatus(expected.Status),
		LastError:     expected.LastError,
		Attempts:      row.Attempts,
		CreatedAt:     row.CreatedAt,
		UpdatedAt:     row.UpdatedAt,
		NextAttemptAt: row.NextAttemptAt,
		Transformer:   expected.Transformer,
	}, response)
}

// CheckCompletedTasks verifies one completed resend task per matching record.
func (b *DLQBatch) CheckCompletedTasks(ctx context.Context, jobID string, count int) {
	b.s.Helper()
	const query = `
	SELECT *
	FROM async_tasks
	WHERE bulk_job_id = $1;
`
	rows := suitex.Rows(ctx, b.s, b.s.DB, pgx.RowToStructByName[taskRow], query, jobID)
	assert.Len(b.s, rows, count)
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		assert.NotEmpty(b.s, row.ID)
		b.checkTask(row, taskRow{
			ID:       row.ID,
			Actor:    b.Actor,
			RecordID: row.RecordID,
			JobID:    &jobID,
			Type:     domain.TaskTypeResend,
			Status:   domain.TaskStatusDone,
		})
		ids = append(ids, row.RecordID)
	}
	assert.ElementsMatch(b.s, messageIDs(b.Matching), ids)
}

// CheckNoTasks verifies that processing the batch did not create per-record tasks.
func (b *DLQBatch) CheckNoTasks(ctx context.Context) {
	b.s.Helper()
	ids := append(messageIDs(b.Matching), messageIDs(b.Excluded)...)
	const query = `
	SELECT COUNT(*)
	FROM async_tasks
	WHERE record_id = ANY($1::text[]);
`
	var count int
	require.NoError(b.s, b.s.DB.QueryRow(ctx, query, ids).Scan(&count))
	assert.Zero(b.s, count)
}

// CheckBulkJob waits for committed job completion and verifies all counters.
func (b *DLQBatch) CheckBulkJob(ctx context.Context, jobID string, expected BulkJobExpected) {
	b.s.Helper()
	var row bulkJobRow
	defer func() {
		if b.s.Failed() {
			b.s.Logf(
				"last bulk job state: id=%s status=%s scheduled=%d processed=%d pending=%d failed=%d last_error=%q",
				jobID,
				row.Status,
				row.ScheduledCount,
				row.ProcessedCount,
				row.PendingCount,
				row.FailedCount,
				row.LastError,
			)
		}
	}()
	const query = `
	SELECT
		actor,
		type,
		status,
		matched_count,
		scheduled_count,
		processed_count,
		failed_count,
		skipped_count,
		pending_count,
		scan_complete,
		last_error,
		created_at,
		updated_at
	FROM bulk_jobs
	WHERE id = $1;
`
	b.s.Eventually(ctx, func() bool {
		row = suitex.One[bulkJobRow](ctx, b.s, b.s.DB, query, jobID)

		return row.Status == domain.TaskStatusDone || row.Status == domain.TaskStatusFailed
	}, "bulk job did not finish: "+jobID)
	assertx.Equal(
		b.s,
		bulkJobRow{
			Actor:          b.Actor,
			Type:           expected.Type,
			Status:         domain.TaskStatusDone,
			MatchedCount:   expected.MatchedCount,
			ScheduledCount: expected.ScheduledCount,
			ProcessedCount: expected.ProcessedCount,
			ScanComplete:   true,
		},
		row,
		cmpopts.IgnoreFields(bulkJobRow{}, "CreatedAt", "UpdatedAt"),
	)
	assert.False(b.s, row.CreatedAt.IsZero())
	assert.False(b.s, row.UpdatedAt.Before(row.CreatedAt))
	var response oapi.BulkJob
	b.request(
		ctx,
		http.MethodGet,
		"/api/bulk-jobs/"+jobID,
		nil,
		&response,
		http.StatusOK,
	)
	assertx.Equal(b.s, oapi.BulkJob{
		ID:             jobID,
		Type:           oapi.TaskType(expected.Type),
		Status:         oapi.TaskStatusDone,
		Filter:         b.apiFilter(),
		MatchedCount:   expected.MatchedCount,
		ScheduledCount: expected.ScheduledCount,
		ProcessedCount: expected.ProcessedCount,
		ScanComplete:   true,
		CreatedAt:      row.CreatedAt,
		UpdatedAt:      row.UpdatedAt,
	}, response)
}

func (b *DLQBatch) checkRecord(ctx context.Context, message Message, status domain.Status) {
	b.s.Helper()
	const query = `
	SELECT
		id,
		topic_name,
		dlq_topic,
		partition,
		offset_num,
		raw_payload,
		message_key,
		headers,
		source_group,
		retry_topic,
		service_name,
		error_details,
		status,
		created_at
	FROM error_records
	WHERE id = $1;
`
	row := suitex.One[recordRow](ctx, b.s, b.s.DB, query, message.ID)
	expected := message.Record
	assertx.Equal(
		b.s,
		recordRow{
			ID:           message.ID,
			Topic:        expected.Topic,
			DLQTopic:     expected.DLQTopic,
			Partition:    expected.Partition,
			Offset:       expected.Offset,
			Payload:      expected.Payload,
			Key:          expected.Key,
			SourceGroup:  expected.SourceGroup,
			RetryTopic:   expected.RetryTopic,
			ServiceName:  expected.ServiceName,
			ErrorDetails: expected.ErrorDetails,
			Status:       status,
		},
		row,
		cmpopts.IgnoreFields(
			recordRow{},

			"Headers",
			"CreatedAt",
		),
	)

	assert.WithinDuration(
		b.s,
		expected.CreatedAt,
		row.CreatedAt,
		time.Millisecond,
	)

	var headers []struct {
		Key   []byte `json:"key"`
		Value []byte `json:"value"`
	}
	require.NoError(b.s, json.Unmarshal(row.Headers, &headers))
	actual := make([]domain.Header, 0, len(headers))
	for _, header := range headers {
		actual = append(actual, domain.Header{Key: string(header.Key), Value: header.Value})
	}
	assertx.Equal(b.s, expected.Headers, actual)
}

func (b *DLQBatch) checkTask(row, expected taskRow) {
	b.s.Helper()
	assertx.Equal(
		b.s,
		expected,
		row,
		cmpopts.IgnoreFields(
			taskRow{},
			"Attempts",
			"CreatedAt",
			"UpdatedAt",
			"NextAttemptAt",
		),
	)
	assert.Positive(b.s, row.Attempts)
	assert.False(b.s, row.CreatedAt.IsZero())
	assert.False(b.s, row.UpdatedAt.Before(row.CreatedAt))
}

func messageIDs(messages []Message) []string {
	ids := make([]string, 0, len(messages))
	for _, message := range messages {
		ids = append(ids, message.ID)
	}

	return ids
}
