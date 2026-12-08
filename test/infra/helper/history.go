//go:build integration

package helper

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/test/infra/suitex"
	assertx "github.com/ArmanKarapetyanG/error-inspector/test/infra/utils"
)

// HistoryExpected describes the immutable audit entries after an action finishes.
type HistoryExpected struct {
	TaskID     string
	JobID      string
	Action     domain.HistoryAction
	Requests   int
	Actions    int
	FromStatus domain.Status
	ToStatus   domain.Status
}

type historyRow struct {
	ID          int64                `db:"id"`
	Kind        domain.HistoryKind   `db:"kind"`
	Actor       string               `db:"actor"`
	Action      domain.HistoryAction `db:"action"`
	RecordID    string               `db:"record_id"`
	ServiceName string               `db:"service_name"`
	Topic       string               `db:"topic_name"`
	Cause       string               `db:"cause"`
	FromStatus  domain.Status        `db:"from_status"`
	ToStatus    domain.Status        `db:"to_status"`
	Successful  bool                 `db:"successful"`
	TaskID      *string              `db:"task_id"`
	JobID       *string              `db:"job_id"`
	LastError   string               `db:"last_error"`
	CreatedAt   time.Time            `db:"created_at"`
}

// CheckNoHistory verifies that ingest alone creates no action or request audit.
func (b *DLQBatch) CheckNoHistory(ctx context.Context) {
	b.s.Helper()
	ids := append(messageIDs(b.Matching), messageIDs(b.Excluded)...)
	var count int
	const query = `
	SELECT COUNT(*)
	FROM dlq_history
	WHERE record_id = ANY($1::text[]);
`
	require.NoError(b.s, b.s.DB.QueryRow(ctx, query, ids).Scan(&count))
	assert.Zero(b.s, count)
}

// CheckHistory verifies exact request/action counts, record metadata and task/job links.
// Call it after CheckTask or CheckBulkJob, whose terminal states commit with their audit entries.
func (b *DLQBatch) CheckHistory(ctx context.Context, expected HistoryExpected) {
	b.s.Helper()
	const query = `
	SELECT *
	FROM dlq_history
	WHERE record_id = ANY($1::text[])
		OR job_id = NULLIF($2, '')
		OR task_id = NULLIF($3, '')
	ORDER BY id;
`
	ids := append(messageIDs(b.Matching), messageIDs(b.Excluded)...)
	rows := suitex.Rows(ctx, b.s, b.s.DB, pgx.RowToStructByName[historyRow], query, ids, expected.JobID, expected.TaskID)
	assert.Len(b.s, rows, expected.Requests+expected.Actions)
	links := b.historyTaskLinks(ctx, expected)
	messages := make(map[string]Message, len(b.Matching))
	for _, message := range b.Matching {
		messages[message.ID] = message
	}

	var requests int
	actionIDs := make([]string, 0, len(b.Matching))
	var requestID int64
	for _, row := range rows {
		want := historyRow{
			Kind:       domain.HistoryKindAction,
			Actor:      b.Actor,
			Action:     expected.Action,
			Successful: true,
		}
		assert.False(b.s, row.CreatedAt.IsZero())
		if expected.JobID != "" {
			want.JobID = &expected.JobID
		}
		if row.Kind != domain.HistoryKindRequest || expected.JobID == "" {
			require.Contains(
				b.s,
				messages,
				row.RecordID,
				"history must not include excluded records",
			)
			record := messages[row.RecordID].Record
			want.RecordID = record.ID
			want.ServiceName = record.ServiceName
			want.Topic = record.Topic
			want.Cause = record.ErrorDetails
		}
		if row.Kind == domain.HistoryKindRequest {
			requests++
			requestID = row.ID
			want.Kind = domain.HistoryKindRequest
			if expected.TaskID != "" {
				want.TaskID = &expected.TaskID
			}
		} else {
			assert.Positive(b.s, requestID, "action history must follow its request")
			assert.Greater(b.s, row.ID, requestID)
			want.FromStatus = expected.FromStatus
			want.ToStatus = expected.ToStatus
			if taskID := links[row.RecordID]; taskID != "" {
				want.TaskID = &taskID
			}
			actionIDs = append(actionIDs, row.RecordID)
		}
		assertx.Equal(
			b.s,
			want,
			row,
			cmpopts.IgnoreFields(historyRow{}, "ID", "CreatedAt"),
		)
	}
	assert.Equal(b.s, expected.Requests, requests)
	assert.Len(b.s, actionIDs, expected.Actions)
	assert.ElementsMatch(
		b.s,
		messageIDs(b.Matching),
		actionIDs,
		"one action per matching record",
	)
	b.checkHistoryAPI(ctx, rows)
}

func (b *DLQBatch) checkHistoryAPI(ctx context.Context, rows []historyRow) {
	b.s.Helper()
	for _, message := range b.Matching {
		for _, kind := range []domain.HistoryKind{domain.HistoryKindAction, domain.HistoryKindRequest} {
			expected := make(map[string]historyRow)
			for _, row := range rows {
				if row.RecordID == message.ID && row.Kind == kind {
					expected[strconv.FormatInt(row.ID, 10)] = row
				}
			}
			query := url.Values{"record_id": {message.ID}, "kind": {string(kind)}}
			var response oapi.HistoryPage
			b.request(
				ctx,
				http.MethodGet,
				"/api/history?"+query.Encode(),
				nil,
				&response,
				http.StatusOK,
			)
			assert.Len(b.s, response.Items, len(expected))
			assert.Empty(b.s, response.NextCursor)
			for _, entry := range response.Items {
				require.Contains(b.s, expected, entry.ID)
				b.checkHistoryEntry(entry, expected[entry.ID])
			}
		}
	}
}

func (b *DLQBatch) checkHistoryEntry(entry oapi.HistoryEntry, expected historyRow) {
	b.s.Helper()
	want := oapi.HistoryEntry{
		ID:          strconv.FormatInt(expected.ID, 10),
		Kind:        oapi.HistoryKind(expected.Kind),
		Actor:       expected.Actor,
		Action:      oapi.HistoryAction(expected.Action),
		RecordID:    expected.RecordID,
		ServiceName: expected.ServiceName,
		Topic:       expected.Topic,
		Cause:       expected.Cause,
		FromStatus:  string(expected.FromStatus),
		ToStatus:    string(expected.ToStatus),
		Status:      oapi.TaskStatusDone,
		Successful:  true,
		CreatedAt:   expected.CreatedAt,
	}
	if expected.TaskID != nil {
		want.TaskID = *expected.TaskID
	}
	if expected.JobID != nil {
		want.JobID = *expected.JobID
	}
	if expected.Kind == domain.HistoryKindRequest {
		want.Filter.RecordID = &expected.RecordID
	}
	assertx.Equal(
		b.s,
		want,
		entry,
		cmpopts.IgnoreFields(oapi.HistoryEntry{}, "UpdatedAt"),
	)
}

func (b *DLQBatch) historyTaskLinks(ctx context.Context, expected HistoryExpected) map[string]string {
	b.s.Helper()
	type taskLink struct {
		ID       string `db:"id"`
		RecordID string `db:"record_id"`
	}
	const query = `
	SELECT
		id,
		record_id
	FROM async_tasks
	WHERE id = NULLIF($1, '')
		OR bulk_job_id = NULLIF($2, '');
`
	rows := suitex.Rows(ctx, b.s, b.s.DB, pgx.RowToStructByName[taskLink], query, expected.TaskID, expected.JobID)
	links := make(map[string]string, len(rows))
	for _, row := range rows {
		links[row.RecordID] = row.ID
	}

	return links
}
