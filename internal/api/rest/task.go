package rest

import (
	"context"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/service"
)

func (h *handler) GetTask(
	ctx context.Context,
	request oapi.GetTaskRequestObject,
) (oapi.GetTaskResponseObject, error) {
	task, err := h.recovery.GetTask(ctx, request.ID)
	if err != nil {
		return nil, err
	}

	return oapi.GetTask200JSONResponse{
		ID:            task.ID,
		RecordID:      task.RecordID,
		Type:          oapi.TaskType(task.Type),
		Status:        oapi.TaskStatus(task.Status),
		Attempts:      task.Attempts,
		LastError:     task.LastError,
		CreatedAt:     task.CreatedAt,
		UpdatedAt:     task.UpdatedAt,
		NextAttemptAt: task.NextAttemptAt,
		Transformer:   toAPITransformer(task.Transformer),
	}, nil
}

func (h *handler) BulkResendRecords(
	ctx context.Context,
	request oapi.BulkResendRecordsRequestObject,
) (oapi.BulkResendRecordsResponseObject, error) {
	id, err := h.startBulk(ctx, domain.TaskTypeResend, request.Body.Filter, request.Body.Transformer)
	if err != nil {
		return nil, err
	}

	return oapi.BulkResendRecords202JSONResponse{Status: "accepted", JobID: id}, nil
}

func (h *handler) BulkProcessRecords(
	ctx context.Context,
	request oapi.BulkProcessRecordsRequestObject,
) (oapi.BulkProcessRecordsResponseObject, error) {
	id, err := h.startBulk(ctx, domain.TaskTypeProcessOK, request.Body.Filter, nil)
	if err != nil {
		return nil, err
	}

	return oapi.BulkProcessRecords202JSONResponse{Status: "accepted", JobID: id}, nil
}

func (h *handler) startBulk(
	ctx context.Context, kind domain.TaskType, filter oapi.RecordFilter, transformer *oapi.Transformer,
) (string, error) {
	selection := fromAPIFilter(filter)
	if err := validateRecordFilter(selection); err != nil {
		return "", err
	}

	return h.recovery.StartBulk(ctx, service.BulkAction{
		Type:        kind,
		Filter:      selection,
		Transformer: fromAPITransformer(transformer),
		Actor:       actorFromContext(ctx),
	})
}

func (h *handler) GetBulkJob(
	ctx context.Context,
	request oapi.GetBulkJobRequestObject,
) (oapi.GetBulkJobResponseObject, error) {
	job, err := h.recovery.GetBulkJob(ctx, request.ID)
	if err != nil {
		return nil, err
	}

	return oapi.GetBulkJob200JSONResponse{
		ID:             job.ID,
		Type:           oapi.TaskType(job.Type),
		Status:         oapi.TaskStatus(job.Status),
		Filter:         toAPIFilter(job.Filter),
		CreatedAt:      job.CreatedAt,
		UpdatedAt:      job.UpdatedAt,
		MatchedCount:   job.MatchedCount,
		ScheduledCount: job.ScheduledCount,
		ProcessedCount: job.ProcessedCount,
		FailedCount:    job.FailedCount,
		SkippedCount:   job.SkippedCount,
		PendingCount:   job.PendingCount,
		ScanComplete:   job.ScanComplete,
		LastError:      job.LastError,
		Transformer:    toAPITransformer(job.Transformer),
	}, nil
}
