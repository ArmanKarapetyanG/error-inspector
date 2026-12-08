package rest

import (
	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

func fromListParams(params oapi.ListRecordsParams, defaultLimit int) domain.ListFilter {
	return domain.ListFilter{
		RecordFilter: fromAPIFilter(oapi.RecordFilter{
			Status:        params.Status,
			ServiceName:   params.ServiceName,
			Topic:         params.Topic,
			RecordID:      params.RecordID,
			OperationID:   params.OperationID,
			CauseContains: params.CauseContains,
			CauseExact:    params.CauseExact,
			DataContains:  params.DataContains,
			CreatedFrom:   params.CreatedFrom,
			CreatedTo:     params.CreatedTo,
		}),
		Limit:     lo.FromPtrOr(params.Limit, defaultLimit),
		Offset:    lo.FromPtr(params.Offset),
		SortBy:    domain.RecordSort(lo.FromPtr(params.SortBy)),
		SortOrder: domain.SortOrder(lo.FromPtr(params.SortOrder)),
	}
}

func fromSummaryParams(params oapi.SummarizeRecordsParams) domain.RecordFilter {
	return fromAPIFilter(oapi.RecordFilter{
		Status:        params.Status,
		ServiceName:   params.ServiceName,
		Topic:         params.Topic,
		RecordID:      params.RecordID,
		OperationID:   params.OperationID,
		CauseContains: params.CauseContains,
		CauseExact:    params.CauseExact,
		DataContains:  params.DataContains,
		CreatedFrom:   params.CreatedFrom,
		CreatedTo:     params.CreatedTo,
	})
}

func fromAPIFilter(filter oapi.RecordFilter) domain.RecordFilter {
	return domain.RecordFilter{
		Status:        domain.Status(lo.FromPtr(filter.Status)),
		ServiceName:   filter.ServiceName,
		Topic:         lo.FromPtr(filter.Topic),
		RecordID:      lo.FromPtr(filter.RecordID),
		OperationID:   lo.FromPtr(filter.OperationID),
		CauseContains: lo.FromPtr(filter.CauseContains),
		CauseExact:    filter.CauseExact,
		DataContains:  lo.FromPtr(filter.DataContains),
		CreatedFrom:   filter.CreatedFrom,
		CreatedTo:     filter.CreatedTo,
	}
}

func toAPIFilter(filter domain.RecordFilter) oapi.RecordFilter {
	return oapi.RecordFilter{
		Status:        lo.EmptyableToPtr(oapi.Status(filter.Status)),
		ServiceName:   filter.ServiceName,
		Topic:         lo.EmptyableToPtr(filter.Topic),
		RecordID:      lo.EmptyableToPtr(filter.RecordID),
		OperationID:   lo.EmptyableToPtr(filter.OperationID),
		CauseContains: lo.EmptyableToPtr(filter.CauseContains),
		CauseExact:    filter.CauseExact,
		DataContains:  lo.EmptyableToPtr(filter.DataContains),
		CreatedFrom:   filter.CreatedFrom,
		CreatedTo:     filter.CreatedTo,
	}
}
