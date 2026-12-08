package rest

import (
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

func validateRequest(r *http.Request, maxBodyBytes int64) error {
	if r.ContentLength > maxBodyBytes {
		return &http.MaxBytesError{Limit: maxBodyBytes}
	}

	return validatePath(r.URL.EscapedPath())
}

func validatePageLimit(limit, maximum int) error {
	if limit < 1 || limit > maximum {
		return &domain.ValidationError{Message: fmt.Sprintf("limit must be between 1 and %d", maximum)}
	}

	return nil
}

func validatePath(escapedPath string) error {
	if path.Clean(escapedPath) != escapedPath {
		return &domain.ValidationError{Message: "path must be canonical"}
	}

	return nil
}

// Generated binding validates values, but does not reject malformed query
// escapes, repeated parameters, or undeclared keys.
func validateQuery(rawQuery string, isRecordList bool) error {
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return &domain.ValidationError{Message: "invalid query parameters"}
	}
	for key, values := range query {
		if len(values) != 1 {
			return &domain.ValidationError{Message: "query parameters must have one value"}
		}
		isEmptyAllowed := key == "service_name" || key == "cause_exact"
		if values[0] == "" && !isEmptyAllowed {
			return &domain.ValidationError{Message: "query parameter must not be empty"}
		}
		switch key {
		case "limit", "offset":
			if !isRecordList {
				return &domain.ValidationError{Message: "summary does not accept pagination parameters"}
			}
		case "sort_by", "sort_order":
			if !isRecordList {
				return &domain.ValidationError{Message: "summary does not accept sorting parameters"}
			}
		case "status", "service_name", "topic", "record_id", "operation_id",
			"cause_contains", "cause_exact", "data_contains", "created_from", "created_to":
		default:
			return &domain.ValidationError{Message: "unknown query parameter"}
		}
	}

	return nil
}

func validateRecordFilter(filter domain.RecordFilter) error {
	hasTimeRange := filter.CreatedFrom != nil && filter.CreatedTo != nil
	if hasTimeRange && filter.CreatedFrom.After(*filter.CreatedTo) {
		return &domain.ValidationError{Message: "created_from must not exceed created_to"}
	}
	values := []string{
		lo.FromPtr(filter.ServiceName),
		filter.Topic,
		filter.RecordID,
		filter.OperationID,
		filter.CauseContains,
		lo.FromPtr(filter.CauseExact),
		filter.DataContains,
	}
	for _, value := range values {
		if strings.ContainsRune(value, 0) {
			return &domain.ValidationError{Message: "filters must not contain nul characters"}
		}
	}

	return nil
}
