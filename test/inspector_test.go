//go:build integration

package test_test

import (
	"crypto/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	kafkaadapter "github.com/ArmanKarapetyanG/error-inspector/internal/adapters/kafka"
	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/test/infra/helper"
	"github.com/ArmanKarapetyanG/error-inspector/test/infra/suitex"
)

func TestInspector_ListSorting(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 3, 2)
	// franz-go measures delivery timeout from the record timestamp.
	createdAt := time.Now().UTC().Truncate(time.Millisecond)
	batch.Matching[0].Record.CreatedAt = createdAt.Add(2 * time.Millisecond)
	batch.Matching[1].Record.CreatedAt = createdAt.Add(time.Millisecond)
	batch.Matching[2].Record.CreatedAt = createdAt.Add(time.Millisecond)
	batch.Excluded[0].Record.CreatedAt = createdAt
	batch.Send(ctx)

	tiedIDs := []string{batch.Matching[1].ID, batch.Matching[2].ID}
	slices.Sort(tiedIDs)
	newestID := batch.Matching[0].ID
	otherServiceID := batch.Excluded[0].ID
	ascendingIDs := []string{otherServiceID, tiedIDs[0], tiedIDs[1], newestID}
	descendingIDs := []string{newestID, tiedIDs[1], tiedIDs[0], otherServiceID}

	batch.CheckRecordOrder(ctx, "created_at", "asc", ascendingIDs)
	batch.CheckRecordOrder(ctx, "created_at", "desc", descendingIDs)
	batch.CheckRecordOrder(ctx, "service_name", "asc", descendingIDs)
	batch.CheckRecordOrder(ctx, "service_name", "desc", []string{otherServiceID, newestID, tiedIDs[1], tiedIDs[0]})
	batch.CheckRecordOrder(ctx, "", "", descendingIDs)
	batch.CheckInvalidRecordSort(ctx, "payload", "asc")
	batch.CheckInvalidRecordSort(ctx, "created_at", "sideways")
}

func TestInspector_Resend(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 1, 0)
	batch.Matching[0].Record.Key = nil
	batch.Send(ctx)
	batch.CheckRecords(ctx, domain.StatusPending)
	batch.CheckNoHistory(ctx)

	taskID := batch.Resend(ctx, batch.Matching[0].ID)
	batch.CheckTask(ctx, taskID, helper.TaskExpected{
		RecordID: batch.Matching[0].ID,
		Type:     domain.TaskTypeResend,
		Status:   domain.TaskStatusDone,
	})
	batch.CheckResentMessages(ctx)
	batch.CheckRecords(ctx, domain.StatusResent)
	batch.CheckHistory(ctx, helper.HistoryExpected{
		TaskID:     taskID,
		Action:     domain.HistoryActionResend,
		Requests:   1,
		Actions:    1,
		FromStatus: domain.StatusPending,
		ToStatus:   domain.StatusResent,
	})
}

func TestInspector_ResendWithTransformer(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 1, 0)
	record := &batch.Matching[0].Record
	// JSONata represents headers as an object of distinct UTF-8 strings.
	record.Headers = slices.DeleteFunc(record.Headers, func(header domain.Header) bool {
		return header.Key != kafkaadapter.FailOpHeaderKey && header.Key != "x-request-id"
	})
	batch.Send(ctx)

	transformer := &oapi.Transformer{
		Payload: new(`{"total": amount * 2}`),
		Headers: new(`{"correlation": $lookup($, "x-request-id"), "error": "removed on replay"}`),
	}
	taskID := batch.ResendWithTransformer(ctx, record.ID, transformer)
	batch.CheckTask(ctx, taskID, helper.TaskExpected{
		RecordID: record.ID, Type: domain.TaskTypeResend, Status: domain.TaskStatusDone,
		Transformer: transformer,
	})

	outgoing := batch.Matching[0]
	outgoing.Record.Payload = []byte(`{"total":200}`)
	outgoing.Record.Headers = []domain.Header{{Key: "correlation", Value: record.Key}}
	batch.CheckKafkaMessages(ctx, []helper.Message{outgoing})
	batch.CheckRecords(ctx, domain.StatusResent)
}

func TestInspector_ResendRejectedByBroker(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 1, 0)
	record := &batch.Matching[0].Record
	// Only this test's retry topic rejects the message. Ingest still uses the regular DLQ limit.
	request := kmsg.NewPtrIncrementalAlterConfigsRequest()
	request.Resources = []kmsg.IncrementalAlterConfigsRequestResource{{
		ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: record.RetryTopic,
		Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{{
			Name: "max.message.bytes", Op: kmsg.IncrementalAlterConfigOpSet, Value: new("2048"),
		}},
	}}
	response, err := request.RequestWith(ctx, s.Producer)
	require.NoError(t, err)
	require.Len(t, response.Resources, 1)
	require.NoError(t, kerr.ErrorForCode(response.Resources[0].ErrorCode))
	record.Payload = make([]byte, 8<<10)
	_, err = rand.Read(record.Payload)
	require.NoError(t, err)
	batch.Send(ctx)
	taskID := batch.Resend(ctx, record.ID)
	batch.CheckTask(ctx, taskID, helper.TaskExpected{
		RecordID: record.ID, Type: domain.TaskTypeResend, Status: domain.TaskStatusFailed,
		LastError: "message exceeds kafka size limit",
	})
	batch.CheckNoKafkaRecords(ctx)
	batch.CheckRecords(ctx, domain.StatusPending)
	var failedActions int
	const failures = `
	SELECT count(*)
	FROM dlq_history
	WHERE task_id = $1
		AND kind = 'action'
		AND NOT successful
		AND from_status = 'pending'
		AND to_status = 'pending'
		AND actor = $2;
`
	require.NoError(t, s.DB.QueryRow(ctx, failures, taskID, s.Actor).Scan(&failedActions))
	require.Equal(t, 1, failedActions)
}

func TestInspector_IngestWithoutRetryMetadata(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 2, 0)
	batch.Matching[0].Record.Headers = []domain.Header{}
	batch.Matching[1].Record.Headers = []domain.Header{{Key: kafkaadapter.FailOpHeaderKey, Value: []byte("{")}}
	batch.Send(ctx)
	repo := testRepository(s, s.DB)
	for _, message := range batch.Matching {
		stored, err := repo.FindByID(ctx, message.ID)
		require.NoError(t, err)
		require.Equal(t, domain.StatusPending, stored.Status)
		require.Equal(t, message.Record.Payload, stored.Payload)
		require.Equal(t, message.Record.Headers, stored.Headers)
		require.Contains(t, stored.ErrorDetails, "fail_op metadata unavailable")
		require.Empty(t, stored.RetryTopic)
		taskID := batch.Resend(ctx, message.ID)
		batch.CheckTask(ctx, taskID, helper.TaskExpected{
			RecordID: message.ID, Type: domain.TaskTypeResend, Status: domain.TaskStatusFailed,
			LastError: "retry topic is missing",
		})
	}
	batch.CheckNoKafkaRecords(ctx)
}

func TestInspector_MarkProcessed(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 1, 0)
	batch.Send(ctx)
	batch.CheckRecords(ctx, domain.StatusPending)
	batch.CheckNoHistory(ctx)

	taskID := batch.MarkProcessed(ctx, batch.Matching[0].ID)
	batch.CheckTask(ctx, taskID, helper.TaskExpected{
		RecordID: batch.Matching[0].ID,
		Type:     domain.TaskTypeProcessOK,
		Status:   domain.TaskStatusDone,
	})
	batch.CheckNoKafkaRecords(ctx)
	batch.CheckRecords(ctx, domain.StatusProcessed)
	batch.CheckHistory(ctx, helper.HistoryExpected{
		TaskID:     taskID,
		Action:     domain.HistoryActionProcessOK,
		Requests:   1,
		Actions:    1,
		FromStatus: domain.StatusPending,
		ToStatus:   domain.StatusProcessed,
	})
	id := batch.Matching[0].ID
	batch.Revert(ctx, id)
	batch.Revert(ctx, id)
	batch.CheckRecords(ctx, domain.StatusPending)
	var reversions int
	const countReversions = `
	SELECT count(*)
	FROM dlq_history
	WHERE record_id = $1
		AND action = 'revert'
		AND kind = 'action'
		AND actor = $2
		AND from_status = 'processed'
		AND to_status = 'pending';
`
	require.NoError(t, s.DB.QueryRow(ctx, countReversions, id, s.Actor).Scan(&reversions))
	require.Equal(t, 1, reversions)
}

func TestInspector_BulkResend(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 10, 2)
	batch.Matching[0].Record.Payload = nil
	batch.Matching[1].Record.Payload = []byte{}
	batch.Matching[1].Record.Key = []byte{}
	batch.Matching[2].Record.Payload = []byte{0, 0xff, 0x80}
	batch.Matching[2].Record.Key = []byte{0xff, 0x80}
	batch.Matching[3].Record.Payload = []byte(`{ "amount": 1.0, "amount": 2 }`)
	batch.Send(ctx)
	batch.CheckRecords(ctx, domain.StatusPending)
	batch.CheckFilter(ctx)
	batch.CheckNoHistory(ctx)

	jobID := batch.BulkResend(ctx)
	batch.CheckBulkJob(ctx, jobID, helper.BulkJobExpected{
		Type:           domain.TaskTypeResend,
		MatchedCount:   10,
		ScheduledCount: 10,
		ProcessedCount: 10,
	})
	batch.CheckCompletedTasks(ctx, jobID, 10)
	batch.CheckResentMessages(ctx)
	batch.CheckRecords(ctx, domain.StatusResent)
	batch.CheckExcludedRecordsUnchanged(ctx)
	batch.CheckHistory(ctx, helper.HistoryExpected{
		JobID:      jobID,
		Action:     domain.HistoryActionResend,
		Requests:   1,
		Actions:    10,
		FromStatus: domain.StatusPending,
		ToStatus:   domain.StatusResent,
	})
}

func TestInspector_BulkMarkProcessed(t *testing.T) {
	ctx, s := suitex.New(t)
	batch := helper.NewDLQBatch(ctx, s, 10, 2)
	batch.Send(ctx)
	batch.CheckRecords(ctx, domain.StatusPending)
	batch.CheckFilter(ctx)
	batch.CheckNoHistory(ctx)

	jobID := batch.BulkMarkProcessed(ctx)
	batch.CheckBulkJob(ctx, jobID, helper.BulkJobExpected{
		Type:           domain.TaskTypeProcessOK,
		MatchedCount:   10,
		ScheduledCount: 10,
		ProcessedCount: 10,
	})
	batch.CheckNoTasks(ctx)
	batch.CheckNoKafkaRecords(ctx)
	batch.CheckRecords(ctx, domain.StatusProcessed)
	batch.CheckExcludedRecordsUnchanged(ctx)
	batch.CheckHistory(ctx, helper.HistoryExpected{
		JobID:      jobID,
		Action:     domain.HistoryActionProcessOK,
		Requests:   1,
		Actions:    10,
		FromStatus: domain.StatusPending,
		ToStatus:   domain.StatusProcessed,
	})
}
