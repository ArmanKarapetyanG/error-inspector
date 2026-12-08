//go:build integration

package helper

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	assertx "github.com/ArmanKarapetyanG/error-inspector/test/infra/utils"
)

// CheckFilter verifies the bulk selection and preservation of original Kafka headers.
func (b *DLQBatch) CheckFilter(ctx context.Context) {
	b.s.Helper()

	query := url.Values{
		"service_name": {*b.Filter.ServiceName},
		"cause_exact":  {*b.Filter.CauseExact},
		"status":       {string(b.Filter.Status)},
		"limit":        {"50"},
		"offset":       {"0"},
	}
	var response oapi.ListResponse
	b.request(
		ctx,
		http.MethodGet,
		"/api/records?"+query.Encode(),
		nil,
		&response,
		http.StatusOK,
	)
	assert.Equal(b.s, int64(len(b.Matching)), response.Total)

	headersByID := make(map[string][]domain.Header, len(b.Matching))
	for _, message := range b.Matching {
		headersByID[message.ID] = message.Record.Headers
	}

	ids := make([]string, 0, len(response.Records))
	for _, record := range response.Records {
		ids = append(ids, record.ID)
		assert.Equal(b.s, oapi.Status(b.Filter.Status), record.Status)
		require.Contains(b.s, headersByID, record.ID)

		headers := make([]domain.Header, 0, len(record.Headers))
		for _, header := range record.Headers {
			decoded := domain.Header{Key: string(b.decodeHeaderBytes(header.Key, header.KeyEncoding))}
			if header.Value != nil {
				decoded.Value = b.decodeHeaderBytes(*header.Value, header.ValueEncoding)
			}
			headers = append(headers, decoded)
		}
		assertx.Equal(b.s, headersByID[record.ID], headers)
	}
	assert.ElementsMatch(b.s, messageIDs(b.Matching), ids)
}

// CheckRecordOrder verifies ordering across pages while retaining the same cause filter.
func (b *DLQBatch) CheckRecordOrder(
	ctx context.Context,
	sortBy string,
	sortOrder string,
	expectedIDs []string,
) {
	b.s.Helper()

	const limit = 2

	query := url.Values{
		"cause_exact": {*b.Filter.CauseExact},
		"limit":       {strconv.Itoa(limit)},
	}
	if sortBy != "" {
		query.Set("sort_by", sortBy)
	}
	if sortOrder != "" {
		query.Set("sort_order", sortOrder)
	}
	for offset := 0; offset <= len(expectedIDs); offset += limit {
		query.Set("offset", strconv.Itoa(offset))
		b.s.Logf("checking records: %s", query.Encode())
		var response oapi.ListResponse
		b.request(
			ctx,
			http.MethodGet,
			"/api/records?"+query.Encode(),
			nil,
			&response,
			http.StatusOK,
		)
		assert.Equal(b.s, int64(len(expectedIDs)), response.Total)
		assert.Equal(b.s, limit, response.Limit)
		assert.Equal(b.s, offset, response.Offset)
		ids := make([]string, 0, len(response.Records))
		for _, record := range response.Records {
			ids = append(ids, record.ID)
		}
		assertx.Equal(b.s, expectedIDs[offset:min(offset+limit, len(expectedIDs))], ids)
	}
}

// CheckInvalidRecordSort verifies that unsupported sorting is rejected before listing records.
func (b *DLQBatch) CheckInvalidRecordSort(ctx context.Context, sortBy, sortOrder string) {
	b.s.Helper()

	query := url.Values{
		"cause_exact": {*b.Filter.CauseExact},
		"sort_by":     {sortBy},
		"sort_order":  {sortOrder},
	}
	var response oapi.ErrorResponse
	b.request(
		ctx,
		http.MethodGet,
		"/api/records?"+query.Encode(),
		nil,
		&response,
		http.StatusBadRequest,
	)
	assert.NotEmpty(b.s, response.Error)
}

// Resend requests one asynchronous replay and returns its task ID.
func (b *DLQBatch) Resend(ctx context.Context, recordID string) string {
	b.s.Helper()
	return b.ResendWithTransformer(ctx, recordID, nil)
}

// ResendWithTransformer requests replay with the supplied payload and header expressions.
func (b *DLQBatch) ResendWithTransformer(ctx context.Context, recordID string, transformer *oapi.Transformer) string {
	b.s.Helper()

	var response oapi.AcceptedResponse
	b.request(
		ctx,
		http.MethodPost,
		"/api/records/"+recordID+"/resend",
		oapi.ResendRequest{Transformer: transformer},
		&response,
		http.StatusAccepted,
	)
	require.NotEmpty(b.s, response.TaskID)
	assertx.Equal(b.s, oapi.AcceptedResponse{Status: oapi.Accepted, TaskID: response.TaskID}, response)

	return response.TaskID
}

// MarkProcessed requests an asynchronous status change and returns its task ID.
func (b *DLQBatch) MarkProcessed(ctx context.Context, recordID string) string {
	b.s.Helper()

	var response oapi.AcceptedResponse
	b.request(
		ctx,
		http.MethodPost,
		"/api/records/"+recordID+"/process",
		nil,
		&response,
		http.StatusAccepted,
	)
	require.NotEmpty(b.s, response.TaskID)
	assertx.Equal(b.s, oapi.AcceptedResponse{Status: oapi.Accepted, TaskID: response.TaskID}, response)

	return response.TaskID
}

// Revert returns the record to pending through the operator API.
func (b *DLQBatch) Revert(ctx context.Context, recordID string) {
	b.s.Helper()
	var result oapi.StatusResponse
	b.request(ctx, http.MethodPost, "/api/records/"+recordID+"/revert", nil, &result, http.StatusOK)
	assertx.Equal(b.s, oapi.StatusResponse{ID: recordID, Status: oapi.StatusPending}, result)
}

// BulkResend submits the fixture's selection and returns the durable job ID.
func (b *DLQBatch) BulkResend(ctx context.Context) string {
	b.s.Helper()

	var response oapi.BulkAcceptedResponse
	b.request(
		ctx,
		http.MethodPost,
		"/api/records/bulk/resend",
		oapi.BulkResendRequest{
			Filter: b.apiFilter(),
		},
		&response,
		http.StatusAccepted,
	)
	require.NotEmpty(b.s, response.JobID)
	assertx.Equal(b.s, oapi.BulkAcceptedResponse{Status: "accepted", JobID: response.JobID}, response)

	return response.JobID
}

// BulkMarkProcessed submits the fixture's selection and returns the durable job ID.
func (b *DLQBatch) BulkMarkProcessed(ctx context.Context) string {
	b.s.Helper()

	var response oapi.BulkAcceptedResponse
	b.request(
		ctx,
		http.MethodPost,
		"/api/records/bulk/process",
		oapi.BulkRequest{
			Filter: b.apiFilter(),
		},
		&response,
		http.StatusAccepted,
	)
	require.NotEmpty(b.s, response.JobID)
	assertx.Equal(b.s, oapi.BulkAcceptedResponse{Status: "accepted", JobID: response.JobID}, response)

	return response.JobID
}

func (b *DLQBatch) apiFilter() oapi.RecordFilter {
	return oapi.RecordFilter{
		Status:      new(oapi.Status(b.Filter.Status)),
		ServiceName: b.Filter.ServiceName,
		CauseExact:  b.Filter.CauseExact,
	}
}

func (b *DLQBatch) decodeHeaderBytes(value string, encoding oapi.HeaderEncoding) []byte {
	b.s.Helper()

	switch encoding {
	case oapi.HeaderEncodingUTF8:
		return []byte(value)
	case oapi.HeaderEncodingBase64:
		decoded, err := base64.StdEncoding.DecodeString(value)
		require.NoError(b.s, err)

		return decoded
	default:
		b.s.Fatalf("unsupported header encoding: %q", encoding)
		return nil
	}
}

func (b *DLQBatch) request(
	ctx context.Context,
	method string,
	path string,
	body any,
	result any,
	status int,
) {
	b.s.Helper()

	var requestBody []byte
	if body != nil {
		encoded, err := json.Marshal(body)
		require.NoError(b.s, err)
		requestBody = encoded
	}
	request, err := http.NewRequestWithContext(ctx, method, b.s.BaseURL+path, bytes.NewReader(requestBody))
	require.NoError(b.s, err)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	response, err := b.s.HTTP.Do(request)
	require.NoError(b.s, err, "%s %s", method, path)
	defer func() { require.NoError(b.s, response.Body.Close()) }()

	responseBody, err := io.ReadAll(response.Body)
	require.NoError(b.s, err)
	require.Equal(b.s, status, response.StatusCode, "%s %s: %s", method, path, responseBody)
	assert.Contains(b.s, response.Header.Get("Content-Type"), "application/json")
	require.NoError(b.s, json.Unmarshal(responseBody, result), "%s %s: %s", method, path, responseBody)
}
