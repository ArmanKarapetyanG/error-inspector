package rest

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"unicode/utf8"

	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/service"
)

func (h *handler) ListRecords(
	ctx context.Context,
	request oapi.ListRecordsRequestObject,
) (oapi.ListRecordsResponseObject, error) {
	filter := fromListParams(request.Params, h.config.DefaultPageLimit)
	if err := validateRecordFilter(filter.RecordFilter); err != nil {
		return nil, err
	}
	if err := validatePageLimit(filter.Limit, h.config.MaxPageLimit); err != nil {
		return nil, err
	}

	page, err := h.records.List(ctx, filter)
	if err != nil {
		return nil, err
	}

	return oapi.ListRecords200JSONResponse{
		Records: lo.Map(page.Records, toAPIRecord),
		Total:   page.Total,
		Limit:   filter.Limit,
		Offset:  filter.Offset,
	}, nil
}

func (h *handler) SummarizeRecords(
	ctx context.Context,
	request oapi.SummarizeRecordsRequestObject,
) (oapi.SummarizeRecordsResponseObject, error) {
	filter := fromSummaryParams(request.Params)
	if err := validateRecordFilter(filter); err != nil {
		return nil, err
	}
	summary, err := h.records.Summary(ctx, filter)
	if err != nil {
		return nil, err
	}

	return oapi.SummarizeRecords200JSONResponse{
		Total:      summary.Total,
		GroupCount: summary.GroupCount,
		Groups: lo.Map(summary.Groups, func(group domain.ServiceCauseCount, _ int) oapi.ServiceCauseCount {
			return oapi.ServiceCauseCount{
				ServiceName: group.ServiceName,
				Cause:       group.Cause,
				Count:       group.Count,
			}
		}),
	}, nil
}

func (h *handler) ListServices(
	ctx context.Context,
	_ oapi.ListServicesRequestObject,
) (oapi.ListServicesResponseObject, error) {
	names, err := h.records.ServiceNames(ctx)
	if err != nil {
		return nil, err
	}

	return oapi.ListServices200JSONResponse{Services: names}, nil
}

func (h *handler) ResendRecord(
	ctx context.Context,
	request oapi.ResendRecordRequestObject,
) (oapi.ResendRecordResponseObject, error) {
	body := lo.FromPtr(request.Body)
	id, err := h.recovery.StartTask(ctx, service.RecordAction{
		Type:        domain.TaskTypeResend,
		RecordID:    request.ID,
		Actor:       actorFromContext(ctx),
		Transformer: fromAPITransformer(body.Transformer),
	})
	if err != nil {
		return nil, err
	}

	return oapi.ResendRecord202JSONResponse{TaskID: id, Status: oapi.Accepted}, nil
}

func (h *handler) ProcessRecord(
	ctx context.Context,
	request oapi.ProcessRecordRequestObject,
) (oapi.ProcessRecordResponseObject, error) {
	id, err := h.recovery.StartTask(ctx, service.RecordAction{
		Type:     domain.TaskTypeProcessOK,
		RecordID: request.ID,
		Actor:    actorFromContext(ctx),
	})
	if err != nil {
		return nil, err
	}

	return oapi.ProcessRecord202JSONResponse{TaskID: id, Status: oapi.Accepted}, nil
}

func (h *handler) RevertRecord(
	ctx context.Context,
	request oapi.RevertRecordRequestObject,
) (oapi.RevertRecordResponseObject, error) {
	if err := h.recovery.RevertProcessed(ctx, request.ID, actorFromContext(ctx)); err != nil {
		return nil, err
	}

	return oapi.RevertRecord200JSONResponse{ID: request.ID, Status: oapi.StatusPending}, nil
}

func toAPIRecord(record domain.ErrorRecord, _ int) oapi.ErrorRecord {
	payload := json.RawMessage(record.Payload)
	encoding := oapi.Json
	switch {
	case record.Payload == nil:
		payload = json.RawMessage("null")
	case !utf8.Valid(payload) || !json.Valid(payload):
		// Base64 contains no JSON control characters, so quoting is lossless.
		payload = json.RawMessage(`"` + base64.StdEncoding.EncodeToString(record.Payload) + `"`)
		encoding = oapi.Base64
	}

	return oapi.ErrorRecord{
		ID:              record.ID,
		Topic:           record.Topic,
		Partition:       record.Partition,
		Offset:          record.Offset,
		Payload:         payload,
		PayloadEncoding: encoding,
		Headers:         lo.Map(record.Headers, toAPIHeader),
		DLQTopic:        record.DLQTopic,
		ServiceName:     record.ServiceName,
		OperationID:     string(record.Key),
		ErrorDetails:    record.ErrorDetails,
		Status:          oapi.Status(record.Status),
		CreatedAt:       record.CreatedAt,
	}
}

func toAPIHeader(header domain.Header, _ int) oapi.RecordHeader {
	row := oapi.RecordHeader{
		Key:           header.Key,
		KeyEncoding:   oapi.HeaderEncodingUTF8,
		ValueEncoding: oapi.HeaderEncodingUTF8,
	}
	if !utf8.ValidString(header.Key) {
		row.Key = base64.StdEncoding.EncodeToString([]byte(header.Key))
		row.KeyEncoding = oapi.HeaderEncodingBase64
	}
	if header.Value != nil {
		value := string(header.Value)
		if !utf8.Valid(header.Value) {
			value = base64.StdEncoding.EncodeToString(header.Value)
			row.ValueEncoding = oapi.HeaderEncodingBase64
		}
		row.Value = &value
	}

	return row
}
