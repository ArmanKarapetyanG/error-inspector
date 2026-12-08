//go:build integration

package test_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ArmanKarapetyanG/error-inspector/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/test/infra/helper"
	"github.com/ArmanKarapetyanG/error-inspector/test/infra/suitex"
	assertx "github.com/ArmanKarapetyanG/error-inspector/test/infra/utils"
)

func TestRepository_RecordDeduplication(t *testing.T) {
	ctx, s := suitex.New(t)
	repo, tx := beginRepositoryTransaction(ctx, s)
	record := domain.ErrorRecord{
		ID: uuid.NewString(), DLQTopic: uuid.NewString(), Partition: 1, Offset: 1,
		Payload: []byte{0, 0xff}, Key: []byte{}, Status: domain.StatusProcessed,
		Headers:   []domain.Header{{Key: "binary\xff", Value: nil}, {Key: "binary\xff", Value: []byte{}}},
		CreatedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	require.NoError(t, repo.Save(ctx, record))
	duplicate := record
	duplicate.ID = uuid.NewString()
	duplicate.Status = domain.StatusPending
	duplicate.Payload = []byte("null")
	require.NoError(t, repo.Save(ctx, duplicate))

	stored, err := repo.FindByID(ctx, record.ID)
	require.NoError(t, err)
	assertx.Equal(t, record, stored)
	var unsearchable bool
	const projection = `
	SELECT payload IS NULL
	FROM error_records
	WHERE id = $1;
`
	require.NoError(t, tx.QueryRow(ctx, projection, record.ID).Scan(&unsearchable))
	assert.True(t, unsearchable)
	_, err = repo.FindByID(ctx, duplicate.ID)
	var notFound *domain.NotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.Equal(t, duplicate.ID, notFound.ID)

	require.NoError(t, tx.Rollback(ctx))
	repo = testRepository(s, s.DB)
	_, err = repo.FindByID(ctx, record.ID)
	require.ErrorAs(t, err, &notFound)

	// Kafka may redeliver the same coordinates under a newly generated public ID.
	replay := record
	replay.ID = uuid.NewString()
	retryRepo, retryTx := beginRepositoryTransaction(ctx, s)
	require.NoError(t, retryRepo.Save(ctx, replay))
	require.NoError(t, retryTx.Commit(ctx))
	stored, err = repo.FindByID(ctx, replay.ID)
	require.NoError(t, err)
	assertx.Equal(t, replay, stored)
	var copies int
	const countRecords = `
	SELECT count(*)
	FROM error_records
	WHERE dlq_topic = $1
		AND partition = $2
		AND offset_num = $3;
`
	require.NoError(t, s.DB.QueryRow(ctx, countRecords, replay.DLQTopic, replay.Partition, replay.Offset).Scan(&copies))
	assert.Equal(t, 1, copies)
	_, err = repo.FindByID(ctx, record.ID)
	require.ErrorAs(t, err, &notFound)
}

func TestRepository_PayloadRoundTrip(t *testing.T) {
	for _, mode := range []pgx.QueryExecMode{
		pgx.QueryExecModeCacheStatement, pgx.QueryExecModeExec, pgx.QueryExecModeSimpleProtocol,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			checkPayloadRoundTrip(t, mode)
		})
	}
}

func checkPayloadRoundTrip(t *testing.T, mode pgx.QueryExecMode) {
	t.Helper()
	ctx, s := suitex.New(t)
	s.DB = poolWithMode(ctx, t, s.DB, mode)
	repo, tx := beginRepositoryTransaction(ctx, s)
	service := uuid.NewString()
	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	// PostgreSQL also accepts arrays beyond encoding/json's 10,000-level nesting limit.
	deepArray := strings.Repeat("[", 10_001) + "0" + strings.Repeat("]", 10_001)
	cases := []struct {
		name       string
		payload    []byte
		projection *string
	}{
		{name: "tombstone"},
		{name: "empty", payload: []byte{}},
		{name: "binary", payload: []byte{0xff, 0x00, 0x5c, 0x80}},
		{name: "JSON wire bytes", payload: []byte("{ \"amount\" : 1.00, \"amount\" : 2 }"), projection: new(`{"amount": 2}`)},
		{name: "JSON null", payload: []byte("null"), projection: new("null")},
		{name: "exact numeric", payload: []byte("9007199254740993"), projection: new("9007199254740993")},
		{name: "invalid JSON", payload: []byte("{")},
		{name: "JSON string containing null character", payload: []byte(`"\u0000"`)},
		{name: "JSONB numeric overflow", payload: []byte("1e200000")},
		{name: "invalid UTF-8 in JSON string", payload: []byte{'"', 0xff, '"'}},
		{name: "escaped backslash before u0000", payload: []byte(`"\\u0000"`), projection: new(`"\\u0000"`)},
		{name: "null character in key", payload: []byte(`{"\u0000": 1}`)},
		{name: "unpaired high surrogate", payload: []byte(`"\uD83D"`)},
		{name: "unpaired low surrogate", payload: []byte(`"\uDE00"`)},
		{name: "surrogate pair", payload: []byte(`"\uD83D\uDE00"`), projection: new(`"😀"`)},
		{name: "JSONB scale overflow", payload: []byte("1e-16384")},
		{name: "number beyond float64", payload: []byte("1e400"), projection: new("1" + strings.Repeat("0", 400))},
		{name: "deeply nested array", payload: []byte(deepArray), projection: &deepArray},
	}
	var expected []domain.ErrorRecord
	for i, tc := range cases {
		record := domain.ErrorRecord{
			ID: uuid.NewString(), DLQTopic: service, ServiceName: service, Offset: int64(i),
			Payload: tc.payload, Key: []byte{0xff, byte(i)}, Status: domain.StatusPending,
			Headers:   []domain.Header{{Key: "x-\xff", Value: []byte{0, 0xff}}, {Key: "x-\xff", Value: []byte{}}},
			CreatedAt: createdAt.Add(time.Duration(i) * time.Second),
		}
		require.NoError(t, repo.Save(ctx, record))
		expected = append(expected, record)
	}
	require.NoError(t, tx.Commit(ctx))
	repo = testRepository(s, s.DB)

	const columns = `
	SELECT column_name || ':' || data_type
	FROM information_schema.columns
	WHERE table_schema = 'public'
		AND table_name = 'error_records'
		AND column_name IN ('raw_payload', 'payload')
	ORDER BY column_name;
`
	require.Equal(t, []string{"payload:jsonb", "raw_payload:bytea"}, suitex.Rows(ctx, s, s.DB, pgx.RowTo[string], columns))
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record, err := repo.FindByID(ctx, expected[i].ID)
			require.NoError(t, err)
			assertx.Equal(t, expected[i], record)
			var raw []byte
			var projection *string
			const readColumns = `
			SELECT
				raw_payload,
				payload::text
			FROM error_records
			WHERE id = $1;
`
			require.NoError(t, s.DB.QueryRow(ctx, readColumns, record.ID).Scan(&raw, &projection))
			assert.Equal(t, tc.payload, raw)
			assert.Equal(t, tc.projection, projection)
		})
	}
	checkPayloadPages(ctx, t, repo, service, expected)
}

func poolWithMode(ctx context.Context, t *testing.T, db *pgxpool.Pool, mode pgx.QueryExecMode) *pgxpool.Pool {
	t.Helper()
	cfg := db.Config()
	cfg.ConnConfig.DefaultQueryExecMode = mode
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

func checkPayloadPages(
	ctx context.Context, t *testing.T, repo *postgres.Repository, service string, expected []domain.ErrorRecord,
) {
	t.Helper()

	page := domain.ListFilter{
		RecordFilter: domain.RecordFilter{ServiceName: &service},
		SortOrder:    domain.SortOrderAsc, Limit: len(expected),
	}
	records, total, err := repo.ListRecords(ctx, page)
	require.NoError(t, err)
	require.EqualValues(t, len(expected), total)
	assertx.Equal(t, expected, records)

	// PostgreSQL searches canonical JSONB, while the result must carry the original wire bytes.
	page.DataContains = `"AMOUNT": 2`
	records, total, err = repo.ListRecords(ctx, page)
	require.NoError(t, err)
	require.EqualValues(t, 1, total)
	assertx.Equal(t, expected[3:4], records)

	page.Offset = 1
	records, total, err = repo.ListRecords(ctx, page)
	require.NoError(t, err)
	require.Empty(t, records)
	require.EqualValues(t, 1, total)
}

func TestRepository_LargePayloadRollback(t *testing.T) {
	ctx, s := suitex.New(t)
	repo, tx := beginRepositoryTransaction(ctx, s)
	record := domain.ErrorRecord{
		ID: uuid.NewString(), DLQTopic: uuid.NewString(),
		Payload: bytes.Repeat([]byte{0xff}, 16<<20), Status: domain.StatusPending, CreatedAt: time.Now(),
	}
	require.NoError(t, repo.Save(ctx, record))
	stored, err := repo.FindByID(ctx, record.ID)
	require.NoError(t, err)
	require.True(t, bytes.Equal(record.Payload, stored.Payload))
	require.NoError(t, tx.Rollback(ctx))
	var count int
	const countRecord = `
	SELECT count(*)
	FROM error_records
	WHERE id = $1;
`
	require.NoError(t, s.DB.QueryRow(ctx, countRecord, record.ID).Scan(&count))
	assert.Zero(t, count)
}

func TestRepository_TaskClaimRecovery(t *testing.T) {
	ctx, s := suitex.New(t)
	repo, tx := beginRepositoryTransaction(ctx, s)
	record := domain.ErrorRecord{
		ID: uuid.NewString(), DLQTopic: uuid.NewString(), Status: domain.StatusPending,
		CreatedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	require.NoError(t, repo.Save(ctx, record))
	task := domain.AsyncTask{
		ID: uuid.NewString(), RecordID: record.ID, Type: domain.TaskTypeProcessOK, Actor: "claim-test",
	}
	require.NoError(t, repo.CreateTask(ctx, task))
	duplicate := task
	duplicate.ID = uuid.NewString()
	var conflict *domain.TaskConflictError
	require.ErrorAs(t, repo.CreateTask(ctx, duplicate), &conflict)
	assert.Equal(t, task.ID, conflict.TaskID)

	var jobID int64
	const findJob = `
	SELECT id
	FROM river_job
	WHERE args ->> 'id' = $1
		AND queue = 'process_ok';
`
	require.NoError(t, tx.QueryRow(ctx, findJob, task.ID).Scan(&jobID))
	transition := func(state string, attempt int, attemptedAt time.Time) {
		t.Helper()
		const setState = `
		UPDATE river_job
		SET
			state = $2::river_job_state,
			attempt = $3,
			attempted_at = $4
		WHERE id = $1;
`
		_, err := tx.Exec(ctx, setState, jobID, state, attempt, attemptedAt)
		require.NoError(t, err)
	}
	// Older task rows may have counted claims independently of River's attempt counter.
	const retainedAttempts = `
	UPDATE async_tasks
	SET
		status = 'in_progress',
		attempts = 3
	WHERE id = $1;
`
	_, err := tx.Exec(ctx, retainedAttempts, task.ID)
	require.NoError(t, err)
	firstAt := time.Now().UTC().Truncate(time.Microsecond)
	transition("running", 1, firstAt)
	first, err := repo.ClaimTask(ctx, task.ID, 1, &firstAt)
	require.NoError(t, err)
	assert.Equal(t, domain.TaskStatusInProgress, first.Status)
	require.Equal(t, 1, first.Attempts)
	transition("retryable", 1, firstAt)
	secondAt := firstAt.Add(time.Second)
	transition("running", 2, secondAt)
	require.Error(t, repo.CompleteTask(ctx, first, domain.StatusProcessed), "River already assigned a newer attempt")
	recovered, err := repo.ClaimTask(ctx, task.ID, 2, &secondAt)
	require.NoError(t, err)
	assert.Equal(t, first.Attempts+1, recovered.Attempts)
	require.Error(t, repo.CompleteTask(ctx, first, domain.StatusProcessed))

	// River can issue the same attempt number again with a different lease start time.
	reissuedAt := secondAt.Add(time.Second)
	transition("running", 2, reissuedAt)
	_, err = repo.ClaimTask(ctx, task.ID, 2, &secondAt)
	require.Error(t, err)
	require.Error(t, repo.CompleteTask(ctx, recovered, domain.StatusProcessed))
	require.Error(t, repo.FailTask(ctx, recovered, "stale failure"))
	current, err := repo.ClaimTask(ctx, task.ID, 2, &reissuedAt)
	require.NoError(t, err)
	require.NoError(t, repo.CompleteTask(ctx, current, domain.StatusProcessed))
	require.Error(t, repo.CompleteTask(ctx, current, domain.StatusProcessed))
	checkCompletedClaim(ctx, s, repo, tx, task)

	require.NoError(t, tx.Rollback(ctx))
	checkRolledBackClaim(s, record.ID, jobID)
}

func checkRolledBackClaim(s *suitex.Suite, recordID string, jobID int64) {
	s.Helper()
	var remaining int
	const countRemaining = `
	SELECT
		(
			SELECT count(*)
			FROM error_records
			WHERE id = $1
		) + (
			SELECT count(*)
			FROM async_tasks
			WHERE record_id = $1
		) + (
			SELECT count(*)
			FROM dlq_history
			WHERE record_id = $1
		) + (
			SELECT count(*)
			FROM river_job
			WHERE id = $2
		);
`
	err := s.DB.QueryRow(s.Context(), countRemaining, recordID, jobID).Scan(&remaining)
	require.NoError(s, err)
	assert.Zero(s, remaining, "all task, record, and audit writes must join the ambient transaction")
}

func TestRepository_CreateRollsBackOnEnqueueFailure(t *testing.T) {
	ctx, s := suitex.New(t)
	// The River insert fails after writing the request and history in the same transaction.
	queue, err := river.NewClient(riverpgxv5.New(s.DB), &river.Config{Schema: "missing_queue_schema"})
	require.NoError(t, err)
	repo := postgres.NewRepository(s.DB, queue, postgres.Config{})
	record := domain.ErrorRecord{
		ID: uuid.NewString(), DLQTopic: uuid.NewString(), Status: domain.StatusPending, CreatedAt: time.Now(),
	}
	require.NoError(t, repo.Save(ctx, record))
	task := domain.AsyncTask{ID: uuid.NewString(), RecordID: record.ID, Type: domain.TaskTypeResend}
	require.ErrorContains(t, repo.CreateTask(ctx, task), "enqueue task")
	_, err = repo.FindTaskByID(ctx, task.ID)
	var missingTask *domain.TaskNotFoundError
	require.ErrorAs(t, err, &missingTask)
	var taskHistory int
	const countHistory = `
	SELECT count(*)
	FROM dlq_history
	WHERE task_id = $1;
`
	require.NoError(t, s.DB.QueryRow(ctx, countHistory, task.ID).Scan(&taskHistory))
	assert.Zero(t, taskHistory)

	job := domain.BulkJob{ID: uuid.NewString(), Type: domain.TaskTypeResend}
	require.ErrorContains(t, repo.CreateBulkJob(ctx, job), "enqueue river jobs")

	_, err = repo.FindBulkJobByID(ctx, job.ID)
	var missing *domain.BulkJobNotFoundError
	require.ErrorAs(t, err, &missing)
	var historyRows int
	const countJobHistory = `
	SELECT count(*)
	FROM dlq_history
	WHERE job_id = $1;
`
	require.NoError(t, s.DB.QueryRow(ctx, countJobHistory, job.ID).Scan(&historyRows))
	assert.Zero(t, historyRows)
}

func TestRepository_BulkWaitsForActiveTask(t *testing.T) {
	ctx, s := suitex.New(t)
	repo, taskTx := beginRepositoryTransaction(ctx, s)
	service := uuid.NewString()
	record := domain.ErrorRecord{
		ID: uuid.NewString(), DLQTopic: service, ServiceName: service, Status: domain.StatusPending, CreatedAt: time.Now(),
	}
	require.NoError(t, testRepository(s, s.DB).Save(ctx, record))
	task := domain.AsyncTask{ID: uuid.NewString(), RecordID: record.ID, Type: domain.TaskTypeProcessOK}
	require.NoError(t, repo.CreateTask(ctx, task))
	// The per-record worker must stay idle until the bulk selection has inspected its task.
	const deferTask = `
	UPDATE river_job
	SET
		state = 'scheduled',
		scheduled_at = now() + INTERVAL '2 minutes'
	WHERE args ->> 'id' = $1;
`
	_, err := taskTx.Exec(ctx, deferTask, task.ID)
	require.NoError(t, err)

	bulkRepo, bulkTx := beginRepositoryTransaction(ctx, s)
	job := domain.BulkJob{
		ID: uuid.NewString(), Type: domain.TaskTypeProcessOK,
		Filter: domain.RecordFilter{ServiceName: &service},
	}
	require.NoError(t, bulkRepo.CreateBulkJob(ctx, job))
	// This record matches the filter but arrived after we captured the partition's high-water mark.
	later := record
	later.ID, later.Offset = uuid.NewString(), record.Offset+1
	require.NoError(t, testRepository(s, s.DB).Save(ctx, later))

	var bulkPID int
	const backendPID = `
	SELECT
		pg_backend_pid();
`
	require.NoError(t, bulkTx.QueryRow(ctx, backendPID).Scan(&bulkPID))
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		job domain.BulkJob
		err error
	}
	finished := make(chan result, 1)
	go func() {
		progress, batchErr := bulkRepo.ProcessBulkBatch(workCtx, job.ID, 10)
		finished <- result{progress, batchErr}
	}()
	s.Eventually(ctx, func() bool {
		var blocked bool
		const blocksBackend = `
		SELECT
			pg_backend_pid() = ANY(pg_blocking_pids($1));
`
		queryErr := taskTx.QueryRow(ctx, blocksBackend, bulkPID).Scan(&blocked)
		require.NoError(t, queryErr)

		return blocked
	}, "bulk worker must wait for the transaction holding the record")
	require.NoError(t, taskTx.Commit(ctx))
	got := <-finished
	require.NoError(t, got.err)
	assert.Equal(t, int64(1), got.job.MatchedCount)
	assert.Equal(t, int64(1), got.job.SkippedCount)
	assert.Zero(t, got.job.ScheduledCount)
	assert.Equal(t, domain.TaskStatusDone, got.job.Status)
	require.NoError(t, bulkTx.Rollback(ctx))
}

func TestRepository_BulkResendOutcomes(t *testing.T) {
	ctx, s := suitex.New(t)
	// Exercise JSONB filter and River argument binding with text-only parameters.
	s.DB = poolWithMode(ctx, t, s.DB, pgx.QueryExecModeSimpleProtocol)
	repo, tx := beginRepositoryTransaction(ctx, s)
	service := uuid.NewString()
	job := domain.BulkJob{
		ID: uuid.NewString(), Type: domain.TaskTypeResend, Actor: "operator\x00\xff\xfe",
		Filter: domain.RecordFilter{ServiceName: &service},
	}
	for i := range 4 {
		record := domain.ErrorRecord{
			ID: uuid.NewString(), DLQTopic: service, ServiceName: service,
			Offset: int64(i), Status: domain.StatusResent, CreatedAt: time.Now(),
		}
		require.NoError(t, repo.Save(ctx, record))
	}
	require.NoError(t, repo.CreateBulkJob(ctx, job))
	var auditActor string
	const findAuditActor = `
	SELECT actor
	FROM dlq_history
	WHERE job_id = $1;
`
	require.NoError(t, tx.QueryRow(ctx, findAuditActor, job.ID).Scan(&auditActor))
	assert.Equal(t, "operator\uFFFD\uFFFD", auditActor)
	progress, err := repo.ProcessBulkBatch(ctx, job.ID, 10)
	require.NoError(t, err)
	assert.Equal(t, auditActor, progress.Actor)
	require.True(t, progress.ScanComplete)
	require.EqualValues(t, 4, progress.PendingCount)

	const startTasks = `
	UPDATE river_job AS job
	SET
		state = 'running',
		attempt = 1,
		attempted_at = $2
	FROM async_tasks AS task
	WHERE task.bulk_job_id = $1
		AND job.kind = 'inspector_task'
		AND job.args ->> 'id' = task.id
	RETURNING task.id;
`
	attemptedAt := time.Now().UTC().Truncate(time.Microsecond)
	taskIDs := suitex.Rows(ctx, s, tx, pgx.RowTo[string], startTasks, job.ID, attemptedAt)
	require.Len(t, taskIDs, 4)
	first, err := repo.ClaimTask(ctx, taskIDs[0], 1, &attemptedAt)
	require.NoError(t, err)
	require.NoError(t, repo.CompleteTask(ctx, first, domain.StatusResent))
	second, err := repo.ClaimTask(ctx, taskIDs[1], 1, &attemptedAt)
	require.NoError(t, err)
	require.NoError(t, repo.FailTask(ctx, second, "delivery failed"))

	const discardJob = `
	UPDATE river_job
	SET
		state = 'discarded',
		finalized_at = now()
	WHERE args ->> 'id' = $1;
`
	_, err = tx.Exec(ctx, discardJob, taskIDs[2])
	require.NoError(t, err)
	const deleteUnfinalizedJob = `
	DELETE FROM river_job
	WHERE args ->> 'id' = $1
		AND finalized_at IS NULL;
`
	_, err = tx.Exec(ctx, deleteUnfinalizedJob, taskIDs[3])
	require.NoError(t, err)
	require.NoError(t, repo.ReconcileRiver(ctx, 1000))

	// Read live outcomes before the bulk worker persists its next checkpoint.
	progress, err = repo.FindBulkJobByID(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.TaskStatusFailed, progress.Status)
	assert.Equal(t, "some resend tasks failed", progress.LastError)
	assert.EqualValues(t, 1, progress.ProcessedCount)
	assert.EqualValues(t, 3, progress.FailedCount)
	assert.Zero(t, progress.PendingCount)
	const findAudit = `
	SELECT
		task_id,
		successful,
		from_status,
		to_status
	FROM dlq_history
	WHERE job_id = $1
		AND kind = 'action'
	ORDER BY id;
`
	actions := suitex.Rows(ctx, s, tx, pgx.RowToStructByNameLax[domain.HistoryEntry], findAudit, job.ID)
	assert.Equal(t, []domain.HistoryEntry{
		{TaskID: first.ID, Successful: true, FromStatus: domain.StatusResent, ToStatus: domain.StatusResent},
		{TaskID: second.ID, Successful: false, FromStatus: domain.StatusResent, ToStatus: domain.StatusResent},
	}, actions)
	checkExternalBulkRetry(ctx, s, tx, repo, job.ID, taskIDs[2])
	require.NoError(t, tx.Rollback(ctx))
}

func checkExternalBulkRetry(
	ctx context.Context, s *suitex.Suite, tx pgx.Tx, repo *postgres.Repository, bulkID, childID string,
) {
	s.Helper()
	progress, err := repo.ProcessBulkBatch(ctx, bulkID, 10)
	require.NoError(s, err)
	require.Equal(s, domain.TaskStatusFailed, progress.Status)
	// River completes the parent job when the bulk worker returns a terminal result.
	const finishParent = `
	UPDATE river_job
	SET
		state = 'completed',
		finalized_at = now()
	WHERE kind = 'inspector_bulk'
		AND args ->> 'id' = $1;
`
	_, err = tx.Exec(ctx, finishParent, bulkID)
	require.NoError(s, err)

	child, err := repo.FindTaskByID(ctx, childID)
	require.NoError(s, err)
	replacement := domain.AsyncTask{ID: uuid.NewString(), RecordID: child.RecordID, Type: domain.TaskTypeProcessOK}
	require.NoError(s, repo.CreateTask(ctx, replacement))
	client, err := river.NewClient(riverpgxv5.New(s.DB), &river.Config{})
	require.NoError(s, err)
	childJob := riverTaskJobID(ctx, s, tx, childID)
	err = pgx.BeginFunc(ctx, tx, func(retryTx pgx.Tx) error {
		retried, retryErr := client.JobRetryTx(ctx, retryTx, childJob)
		if retryErr != nil {
			return retryErr
		}

		return repo.SyncRiverJobTx(ctx, retryTx, retried, "retry")
	})
	var conflict *domain.TaskConflictError
	require.ErrorAs(s, err, &conflict)
	require.Equal(s, replacement.ID, conflict.TaskID)
	queued, err := client.JobGetTx(ctx, tx, childJob)
	require.NoError(s, err)
	require.Equal(s, "discarded", string(queued.State))

	_, err = client.JobRetryTx(ctx, tx, childJob)
	require.NoError(s, err)
	require.NoError(s, repo.ReconcileRiver(ctx, 1000))
	child, err = repo.FindTaskByID(ctx, childID)
	require.NoError(s, err)
	require.Equal(s, domain.TaskStatusFailed, child.Status)
	queued, err = client.JobGetTx(ctx, tx, childJob)
	require.NoError(s, err)
	require.Equal(s, "cancelled", string(queued.State))
	active, err := repo.FindTaskByID(ctx, replacement.ID)
	require.NoError(s, err)
	require.Equal(s, domain.TaskStatusPending, active.Status)

	_, err = client.JobCancelTx(ctx, tx, riverTaskJobID(ctx, s, tx, replacement.ID))
	require.NoError(s, err)
	require.NoError(s, repo.ReconcileRiver(ctx, 1000))
	_, err = client.JobRetryTx(ctx, tx, childJob)
	require.NoError(s, err)
	require.NoError(s, repo.ReconcileRiver(ctx, 1000))
	progress, err = repo.FindBulkJobByID(ctx, bulkID)
	require.NoError(s, err)
	require.Equal(s, domain.TaskStatusInProgress, progress.Status)
	require.EqualValues(s, 1, progress.PendingCount)
	require.NoError(s, repo.ReconcileRiver(ctx, 1000))
	const countRechecks = `
	SELECT count(*)
	FROM river_job
	WHERE kind = 'inspector_bulk'
		AND args ->> 'id' = $1
		AND finalized_at IS NULL;
`
	var rechecks int
	require.NoError(s, tx.QueryRow(ctx, countRechecks, bulkID).Scan(&rechecks))
	require.Equal(s, 1, rechecks)
}

func riverTaskJobID(ctx context.Context, t testing.TB, tx pgx.Tx, taskID string) int64 {
	t.Helper()
	const query = `
	SELECT id
	FROM river_job
	WHERE kind = 'inspector_task'
		AND args ->> 'id' = $1;
`
	var id int64
	require.NoError(t, tx.QueryRow(ctx, query, taskID).Scan(&id))

	return id
}

func TestRiverUI_CancelAndRetry(t *testing.T) {
	ctx, s := suitex.New(t)
	repo, tx := beginRepositoryTransaction(ctx, s)
	record := domain.ErrorRecord{
		ID:        uuid.NewString(),
		DLQTopic:  uuid.NewString(),
		Status:    domain.StatusPending,
		CreatedAt: time.Now(),
	}
	task := domain.AsyncTask{
		ID:       uuid.NewString(),
		RecordID: record.ID,
		Type:     domain.TaskTypeProcessOK,
		Actor:    "river-ui-test",
	}
	require.NoError(t, repo.Save(ctx, record))
	require.NoError(t, repo.CreateTask(ctx, task))
	var id string
	const scheduleJob = `
	UPDATE river_job
	SET
		state = 'scheduled',
		scheduled_at = now() + INTERVAL '1 hour'
	WHERE args ->> 'id' = $1
	RETURNING id::text;
`
	scheduleErr := tx.QueryRow(ctx, scheduleJob, task.ID).Scan(&id)
	require.NoError(t, scheduleErr)
	require.NoError(t, tx.Commit(ctx))
	repo = testRepository(s, s.DB)

	for _, step := range []struct{ method, path, content string }{
		{http.MethodGet, "/river/", "<html"},
		{http.MethodGet, "/river/api/jobs/" + id, task.ID},
		{http.MethodPost, "/river/api/jobs/cancel", "OK"},
		{http.MethodPost, "/river/api/jobs/retry", "OK"},
	} {
		req, err := http.NewRequestWithContext(ctx, step.method, s.BaseURL+step.path, nil)
		require.NoError(t, err)
		if step.method == http.MethodPost {
			req.Body = io.NopCloser(strings.NewReader(fmt.Sprintf(`{"ids":[%q]}`, id)))
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := s.HTTP.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		require.Equal(t, http.StatusOK, res.StatusCode, string(body))
		require.Contains(t, strings.ToLower(string(body)), strings.ToLower(step.content))
		if step.path == "/river/api/jobs/cancel" {
			requests, lookupErr := repo.FindHistory(ctx, domain.HistoryFilter{
				Kind: domain.HistoryKindRequest, RecordID: record.ID, Limit: 2,
			})
			require.NoError(t, lookupErr)
			require.Len(t, requests.Items, 1)
			require.Equal(t, task.ID, requests.Items[0].TaskID)
			require.Equal(t, domain.TaskStatusFailed, requests.Items[0].Status)
			require.Equal(t, "job cancelled", requests.Items[0].LastError)
			actions, lookupErr := repo.FindHistory(ctx, domain.HistoryFilter{
				Kind: domain.HistoryKindAction, RecordID: record.ID, Limit: 1,
			})
			require.NoError(t, lookupErr)
			require.Empty(t, actions.Items)
		}
	}
	s.Eventually(ctx, func() bool {
		current, err := repo.FindTaskByID(t.Context(), task.ID)
		require.NoError(t, err)

		return current.Status == domain.TaskStatusDone
	}, "retried River job must complete the original task")
	checkCompletedClaim(ctx, s, repo, s.DB, task)
}

func TestRiver_RescueInterruptedTask(t *testing.T) {
	t.Run("after claim", func(t *testing.T) {
		checkInterruptedTask(t, false)
	})
	t.Run("after committed failure", func(t *testing.T) {
		checkInterruptedTask(t, true)
	})
}

func checkInterruptedTask(t *testing.T, failed bool) {
	t.Helper()
	ctx, s := suitex.New(t)
	repo, tx := beginRepositoryTransaction(ctx, s)
	record := domain.ErrorRecord{
		ID:        uuid.NewString(),
		DLQTopic:  uuid.NewString(),
		Status:    domain.StatusPending,
		CreatedAt: time.Now(),
	}
	task := domain.AsyncTask{
		ID:       uuid.NewString(),
		RecordID: record.ID,
		Type:     domain.TaskTypeProcessOK,
		Actor:    "rescue-test",
	}
	require.NoError(t, repo.Save(ctx, record))
	require.NoError(t, repo.CreateTask(ctx, task))
	// Give River's rescuer the abandoned lease without running the worker's finalizer.
	const interruptJob = `
	UPDATE river_job
	SET
		state = 'running',
		attempt = 1,
		attempted_at = now() - INTERVAL '2 hours',
		attempted_by = ARRAY['stopped-worker']
	WHERE args ->> 'id' = $1
	RETURNING
		id,
		attempted_at;
`
	var jobID int64
	var attemptedAt time.Time
	require.NoError(t, tx.QueryRow(ctx, interruptJob, task.ID).Scan(&jobID, &attemptedAt))
	claim, err := repo.ClaimTask(ctx, task.ID, 1, &attemptedAt)
	require.NoError(t, err)
	if failed {
		require.NoError(t, repo.FailTask(ctx, claim, "delivery permanently failed"))
	}
	require.NoError(t, tx.Commit(ctx))
	repo = testRepository(s, s.DB)
	if failed {
		checkFailedTaskRescue(ctx, s, repo, task, jobID)

		return
	}
	s.Eventually(ctx, func() bool {
		got, lookupErr := repo.FindTaskByID(t.Context(), task.ID)
		require.NoError(t, lookupErr)

		return got.Status == domain.TaskStatusDone && got.Attempts == 2
	}, "River must recover the interrupted job without a new request")
	checkCompletedClaim(ctx, s, repo, s.DB, task)
}

func checkFailedTaskRescue(
	ctx context.Context, s *suitex.Suite, repo *postgres.Repository, task domain.AsyncTask, jobID int64,
) {
	s.Helper()
	client, err := river.NewClient(riverpgxv5.New(s.DB), &river.Config{})
	require.NoError(s, err)
	job, err := client.JobGet(ctx, jobID)
	require.NoError(s, err)
	require.Contains(s, string(job.Metadata), "cancel_attempted_at")
	s.Eventually(ctx, func() bool {
		job, err = client.JobGet(ctx, jobID)
		require.NoError(s, err)

		return job.State == rivertype.JobStateCancelled
	}, "River must cancel the abandoned job after the worker committed its permanent failure")
	require.NoError(s, repo.ReconcileRiver(ctx, 1000))
	current, err := repo.FindTaskByID(ctx, task.ID)
	require.NoError(s, err)
	require.Equal(s, domain.TaskStatusFailed, current.Status)
	require.Equal(s, 1, current.Attempts)
	require.Equal(s, "delivery permanently failed", current.LastError)
	filter := domain.HistoryFilter{Kind: domain.HistoryKindAction, RecordID: task.RecordID, Limit: 3}
	failed, err := repo.FindHistory(ctx, filter)
	require.NoError(s, err)
	require.Len(s, failed.Items, 1)
	require.Equal(s, task.ID, failed.Items[0].TaskID)
	require.False(s, failed.Items[0].Successful)

	retryFailedBacklogTask(ctx, s, client, task.ID, jobID)
	s.Eventually(ctx, func() bool {
		current, err = repo.FindTaskByID(ctx, task.ID)
		require.NoError(s, err)

		return current.Status == domain.TaskStatusDone && current.Attempts == 2
	}, "an explicit retry after rescue must allow a new action")
	retried, err := repo.FindHistory(ctx, filter)
	require.NoError(s, err)
	require.Len(s, retried.Items, 2)
	assert.Equal(s, task.ID, retried.Items[0].TaskID)
	assert.True(s, retried.Items[0].Successful)
	assert.Equal(s, failed.Items[0].ID, retried.Items[1].ID)
}

func retryFailedBacklogTask(
	ctx context.Context, s *suitex.Suite, client *river.Client[pgx.Tx], taskID string, jobID int64,
) {
	s.Helper()
	_, tx := beginRepositoryTransaction(ctx, s)
	const retainedAttempts = `
	UPDATE async_tasks
	SET attempts = 3
	WHERE id = $1;
`
	_, err := tx.Exec(ctx, retainedAttempts, taskID)
	require.NoError(s, err)
	_, err = client.JobRetryTx(ctx, tx, jobID)
	require.NoError(s, err)

	// A worker can fetch the manual retry before the periodic sweep sees it.
	probe, err := tx.Begin(ctx)
	require.NoError(s, err)
	const fetch = `
	UPDATE river_job
	SET
		state = 'running',
		attempt = attempt + 1,
		attempted_at = clock_timestamp()
	WHERE id = $1
	RETURNING
		attempt,
		attempted_at;
`
	var attempt int
	var attemptedAt time.Time
	require.NoError(s, probe.QueryRow(ctx, fetch, jobID).Scan(&attempt, &attemptedAt))
	claim, err := testRepository(s, probe).ClaimTask(ctx, taskID, attempt, &attemptedAt)
	require.NoError(s, err)
	require.Equal(s, domain.TaskStatusInProgress, claim.Status)
	require.Equal(s, 2, claim.Attempts)

	// Release the queued retry so the real worker performs and records the action.
	require.NoError(s, probe.Rollback(ctx))
	require.NoError(s, tx.Commit(ctx))
}

func TestRiver_RetriesAfterAcknowledgedSend(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 1, 0)
	batch.Send(ctx)
	message := batch.Matching[0]
	repo, tx := beginRepositoryTransaction(ctx, s)
	taskID := uuid.NewString()
	require.NoError(t, repo.CreateTask(ctx, domain.AsyncTask{
		ID: taskID, RecordID: message.ID, Actor: batch.Actor, Type: domain.TaskTypeResend,
	}))
	var riverID int64
	const scheduleJob = `
	UPDATE river_job
	SET
		state = 'scheduled',
		scheduled_at = now() + INTERVAL '1 hour'
	WHERE args ->> 'id' = $1
	RETURNING id;
`
	require.NoError(t, tx.QueryRow(ctx, scheduleJob, taskID).Scan(&riverID))
	require.NoError(t, tx.Commit(ctx))

	// The worker can read and publish the record while this lock blocks its completion transaction.
	_, lock := beginRepositoryTransaction(ctx, s)
	const lockRecord = `
	SELECT id
	FROM error_records
	WHERE id = $1
	FOR UPDATE;
`
	_, err := lock.Exec(ctx, lockRecord, message.ID)
	require.NoError(t, err)
	client, err := river.NewClient(riverpgxv5.New(s.DB), &river.Config{})
	require.NoError(t, err)
	_, err = client.JobRetry(ctx, riverID)
	require.NoError(t, err)
	var firstError string
	s.Eventually(ctx, func() bool {
		const failedAttempt = `
		SELECT coalesce(errors[1] ->> 'error', '')
		FROM river_job
		WHERE id = $1;
`
		require.NoError(t, s.DB.QueryRow(ctx, failedAttempt, riverID).Scan(&firstError))

		return firstError != ""
	}, "River must record the timed out completion attempt")
	require.Contains(t, firstError, "lock record")
	require.NoError(t, lock.Rollback(ctx))

	batch.CheckTask(ctx, taskID, helper.TaskExpected{
		RecordID: message.ID, Type: domain.TaskTypeResend, Status: domain.TaskStatusDone,
	})
	// Repeat the River delivery after the application has committed its result.
	// Cleaning the final River row afterwards must leave the task and its audit available.
	var attempt int
	const stateQuery = `
	SELECT
		id,
		attempt,
		state = 'completed'
	FROM river_job
	WHERE kind = 'inspector_task'
		AND args = jsonb_build_object('id', $1::text);
`
	s.Eventually(ctx, func() bool {
		var completed bool
		require.NoError(t, s.DB.QueryRow(ctx, stateQuery, taskID).Scan(&riverID, &attempt, &completed))

		return completed
	}, "original River delivery has completed")
	_, err = client.JobRetry(ctx, riverID)
	require.NoError(t, err)
	s.Eventually(ctx, func() bool {
		var currentAttempt int
		var completed bool
		require.NoError(t, s.DB.QueryRow(ctx, stateQuery, taskID).Scan(&riverID, &currentAttempt, &completed))

		return completed && currentAttempt > attempt
	}, "River completed the redelivery of the same task")
	const deleteCompletedJob = `
	DELETE FROM river_job
	WHERE id = $1
		AND state = 'completed';
`
	removed, err := s.DB.Exec(ctx, deleteCompletedJob, riverID)
	require.NoError(t, err)
	require.EqualValues(t, 1, removed.RowsAffected())
	batch.CheckKafkaMessages(ctx, []helper.Message{message, message})
	batch.CheckHistory(ctx, helper.HistoryExpected{
		TaskID: taskID, Action: domain.HistoryActionResend, Requests: 1, Actions: 1,
		FromStatus: domain.StatusPending, ToStatus: domain.StatusResent,
	})
}

func beginRepositoryTransaction(ctx context.Context, s *suitex.Suite) (*postgres.Repository, pgx.Tx) {
	s.Helper()
	tx, err := s.DB.Begin(ctx)
	require.NoError(s, err)
	s.Cleanup(func() {
		if rollbackErr := tx.Rollback(context.WithoutCancel(ctx)); !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			require.NoError(s, rollbackErr)
		}
	})

	return testRepository(s, tx), tx
}

func testRepository(s *suitex.Suite, db postgres.DB) *postgres.Repository {
	s.Helper()
	queue, err := river.NewClient(riverpgxv5.New(s.DB), &river.Config{})
	require.NoError(s, err)

	return postgres.NewRepository(db, queue, postgres.Config{SummaryGroupLimit: 500})
}

func checkCompletedClaim(
	ctx context.Context,
	s *suitex.Suite,
	repo *postgres.Repository,
	db postgres.DB,
	task domain.AsyncTask,
) {
	s.Helper()

	completed, err := repo.FindTaskByID(ctx, task.ID)
	require.NoError(s, err)
	assert.Equal(s, domain.TaskStatusDone, completed.Status)
	record, err := repo.FindByID(ctx, task.RecordID)
	require.NoError(s, err)
	assert.Equal(s, domain.StatusProcessed, record.Status)

	type action struct {
		Kind   domain.HistoryKind   `db:"kind"`
		Actor  string               `db:"actor"`
		Action domain.HistoryAction `db:"action"`
		From   domain.Status        `db:"from_status"`
		To     domain.Status        `db:"to_status"`
		TaskID string               `db:"task_id"`
	}
	const listActions = `
	SELECT
		kind,
		actor,
		action,
		from_status,
		to_status,
		task_id
	FROM dlq_history
	WHERE record_id = $1
	ORDER BY id;
`
	history := suitex.Rows(ctx, s, db, pgx.RowToStructByName[action], listActions, task.RecordID)
	assertx.Equal(s, []action{
		{Kind: domain.HistoryKindRequest, Actor: task.Actor, Action: domain.HistoryActionProcessOK, TaskID: task.ID},
		{
			Kind: domain.HistoryKindAction, Actor: task.Actor, Action: domain.HistoryActionProcessOK,
			From: domain.StatusPending, To: domain.StatusProcessed, TaskID: task.ID,
		},
	}, history)
}

func TestRepository_JSONSearch(t *testing.T) {
	ctx, s := suitex.New(t)
	repo, tx := beginRepositoryTransaction(ctx, s)
	filter, hits := seedSearchRecords(ctx, t, repo)
	service := *filter.ServiceName
	list := domain.ListFilter{RecordFilter: filter, Limit: 2, Offset: 1, SortOrder: domain.SortOrderAsc}
	page, total, err := repo.ListRecords(ctx, list)
	require.NoError(t, err)
	require.EqualValues(t, 4, total)
	require.Len(t, page, 2)
	assert.Equal(t, hits[1], page[0].ID)
	assert.Equal(t, hits[2], page[1].ID)
	list.Offset = 10
	page, total, err = repo.ListRecords(ctx, list)
	require.NoError(t, err)
	require.Empty(t, page)
	require.EqualValues(t, 4, total)
	summaryRepo := postgres.NewRepository(tx, nil, postgres.Config{SummaryGroupLimit: 2})
	summary, err := summaryRepo.SummarizeRecords(ctx, filter)
	require.NoError(t, err)
	require.EqualValues(t, 4, summary.Total)
	require.EqualValues(t, 3, summary.GroupCount)
	require.Equal(t, []domain.ServiceCauseCount{
		{ServiceName: service, Cause: "timeout", Count: 2},
		{ServiceName: service, Cause: "busy", Count: 1},
	}, summary.Groups)
}

func TestRepository_BulkResume(t *testing.T) {
	ctx, s := suitex.New(t)
	repo, tx := beginRepositoryTransaction(ctx, s)
	filter, hits := seedSearchRecords(ctx, t, repo)
	service := *filter.ServiceName

	job := domain.BulkJob{ID: uuid.NewString(), Type: domain.TaskTypeProcessOK, Filter: filter}
	require.NoError(t, repo.CreateBulkJob(ctx, job))
	// Drive each batch explicitly, including a fresh repository after a committed checkpoint.
	const deferJob = `
	UPDATE river_job
	SET
		state = 'scheduled',
		scheduled_at = now() + INTERVAL '1 hour'
	WHERE args ->> 'id' = $1;
`
	_, err := tx.Exec(ctx, deferJob, job.ID)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	repo = testRepository(s, s.DB)
	for partition := range 3 {
		later := domain.ErrorRecord{
			ID: uuid.NewString(), DLQTopic: service, ServiceName: service, Partition: partition, Offset: 1000,
			Status: domain.StatusPending, Payload: []byte(`{"error":"Wild_%Token"}`), CreatedAt: time.Now(),
		}
		require.NoError(t, repo.Save(ctx, later))
	}
	progress, err := repo.ProcessBulkBatch(ctx, job.ID, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, progress.ProcessedCount)
	repo = testRepository(s, s.DB)
	for i := 2; i <= len(hits)+1; i++ {
		progress, err = repo.ProcessBulkBatch(ctx, job.ID, 1)
		require.NoError(t, err)
		require.EqualValues(t, min(i, len(hits)), progress.ProcessedCount)
	}
	require.Equal(t, domain.TaskStatusDone, progress.Status)
	require.EqualValues(t, len(hits), progress.MatchedCount)
	const processed = `
	SELECT id
	FROM error_records
	WHERE service_name = $1
		AND status = 'processed';
`
	require.ElementsMatch(t, hits, suitex.Rows(ctx, s, s.DB, pgx.RowTo[string], processed, service))

	repo, _ = beginRepositoryTransaction(ctx, s)
	filter.DataContains = "absent"
	empty := domain.BulkJob{ID: uuid.NewString(), Type: domain.TaskTypeProcessOK, Filter: filter}
	require.NoError(t, repo.CreateBulkJob(ctx, empty))
	progress, err = repo.ProcessBulkBatch(ctx, empty.ID, 1)
	require.NoError(t, err)
	require.Equal(t, domain.TaskStatusDone, progress.Status)
	require.Zero(t, progress.MatchedCount)
	require.Zero(t, progress.ProcessedCount)
}

func seedSearchRecords(ctx context.Context, t *testing.T, repo *postgres.Repository) (domain.RecordFilter, []string) {
	t.Helper()

	service := uuid.NewString()
	first := time.Now().UTC().Truncate(time.Microsecond)
	var hits []string
	for i := range 105 {
		record := domain.ErrorRecord{
			ID: uuid.NewString(), DLQTopic: service, ServiceName: service, Offset: int64(i), Status: domain.StatusPending,
			ErrorDetails: "timeout", CreatedAt: first.Add(time.Duration(i) * time.Second), Payload: []byte(`{"error":"miss"}`),
		}
		switch i {
		case 102:
			record.ErrorDetails = "busy"
		case 103:
			record.ErrorDetails = "retry"
		case 99:
			record.Payload = []byte(`{"error":"WildX%Token"}`)
		case 100:
			record.Payload = []byte(`{"error":"Wild_longerToken"}`)
		}
		if i >= 101 {
			record.Partition = i % 2
			record.Payload = []byte(`{ "error": "ignored", "error": "Wild_%Token" }`)
			hits = append(hits, record.ID)
		}
		require.NoError(t, repo.Save(ctx, record))
	}
	filter := domain.RecordFilter{ServiceName: &service, DataContains: `"ERROR": "wild_%token"`}

	return filter, hits
}
