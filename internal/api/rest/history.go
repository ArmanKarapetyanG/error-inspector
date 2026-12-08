package rest

import (
	"context"

	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

func (h *handler) ListHistory(
	ctx context.Context,
	request oapi.ListHistoryRequestObject,
) (oapi.ListHistoryResponseObject, error) {
	page, err := h.history.List(ctx, fromHistoryParams(request.Params))
	if err != nil {
		return nil, err
	}

	return oapi.ListHistory200JSONResponse{
		Items:      lo.Map(page.Items, toAPIHistory),
		NextCursor: page.NextCursor,
	}, nil
}

func fromHistoryParams(params oapi.ListHistoryParams) domain.HistoryFilter {
	return domain.HistoryFilter{
		Kind:        domain.HistoryKind(params.Kind),
		Action:      domain.HistoryAction(lo.FromPtr(params.Action)),
		Actor:       lo.FromPtr(params.Actor),
		RecordID:    lo.FromPtr(params.RecordID),
		CreatedFrom: params.CreatedFrom,
		CreatedTo:   params.CreatedTo,
		Before:      lo.FromPtr(params.Before),
		Limit:       lo.FromPtr(params.Limit),
	}
}

func toAPIHistory(entry domain.HistoryEntry, _ int) oapi.HistoryEntry {
	result := oapi.HistoryEntry{
		ID:             entry.ID,
		Kind:           oapi.HistoryKind(entry.Kind),
		Actor:          entry.Actor,
		Action:         oapi.HistoryAction(entry.Action),
		RecordID:       entry.RecordID,
		ServiceName:    entry.ServiceName,
		Topic:          entry.Topic,
		Cause:          entry.Cause,
		FromStatus:     string(entry.FromStatus),
		ToStatus:       string(entry.ToStatus),
		Successful:     entry.Successful,
		TaskID:         entry.TaskID,
		JobID:          entry.JobID,
		Status:         oapi.TaskStatus(entry.Status),
		CreatedAt:      entry.CreatedAt,
		UpdatedAt:      entry.UpdatedAt,
		Filter:         toAPIFilter(entry.Filter),
		Transformer:    lo.FromPtr(toAPITransformer(entry.Transformer)),
		LastError:      entry.LastError,
		MatchedCount:   entry.MatchedCount,
		ScheduledCount: entry.ScheduledCount,
		ProcessedCount: entry.ProcessedCount,
		FailedCount:    entry.FailedCount,
		SkippedCount:   entry.SkippedCount,
		PendingCount:   entry.PendingCount,
	}
	if event := entry.River; event != nil {
		result.River = &oapi.RiverHistoryEvent{
			JobID:   event.JobID,
			Event:   oapi.RiverEventType(event.Event),
			Attempt: event.Attempt,
		}
	}

	return result
}
