package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	nethttpmiddleware "github.com/oapi-codegen/nethttp-middleware"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/retryable"
)

type responseWriter struct {
	http.ResponseWriter
	status           int
	isHead           bool
	hasWrittenHeader bool
}

func (w *responseWriter) WriteHeader(status int) {
	if w.hasWrittenHeader {
		return
	}
	w.status = status
	w.hasWrittenHeader = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Write(body []byte) (int, error) {
	if !w.hasWrittenHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.isHead {
		return len(body), nil
	}

	return w.ResponseWriter.Write(body)
}

func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (h *handler) writeRequestError(w http.ResponseWriter, r *http.Request, err error) {
	if _, isTooLarge := errors.AsType[*http.MaxBytesError](err); isTooLarge {
		h.writeError(w, r, err)
		return
	}
	h.writeJSON(
		w,
		r,
		http.StatusBadRequest,
		oapi.ErrorResponse{Error: "invalid request parameters"},
	)
}

func (h *handler) writeValidationError(
	_ context.Context,
	err error,
	w http.ResponseWriter,
	r *http.Request,
	opts nethttpmiddleware.ErrorHandlerOpts,
) {
	if opts.StatusCode >= http.StatusInternalServerError {
		h.writeError(w, r, err)
		return
	}
	h.writeRequestError(w, r, err)
}

func (h *handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	// A generated response may fail while writing after its headers were sent.
	if response, ok := w.(*responseWriter); ok && response.hasWrittenHeader {
		h.logger.ErrorCtx(r.Context(), "write response failed", logx.Error(err))
		return
	}
	status := http.StatusInternalServerError
	message := "internal server error"
	var taskID *string
	validation, isValidation := errors.AsType[*domain.ValidationError](err)
	_, isNotFound := errors.AsType[*domain.NotFoundError](err)
	_, isTaskNotFound := errors.AsType[*domain.TaskNotFoundError](err)
	_, isBulkJobNotFound := errors.AsType[*domain.BulkJobNotFoundError](err)
	bodyLimit, isTooLarge := errors.AsType[*http.MaxBytesError](err)
	conflict, isConflict := errors.AsType[*domain.TaskConflictError](err)
	_, isUnauthenticated := errors.AsType[*domain.UnauthenticatedError](err)
	_, isForbidden := errors.AsType[*domain.ForbiddenError](err)
	switch {
	case isUnauthenticated:
		status, message = http.StatusUnauthorized, "authentication required"
		w.Header().Set("WWW-Authenticate", "Bearer")
	case isForbidden:
		status, message = http.StatusForbidden, "access denied"
	case isNotFound:
		status, message = http.StatusNotFound, "record not found"
	case isTaskNotFound:
		status, message = http.StatusNotFound, "task not found"
	case isBulkJobNotFound:
		status, message = http.StatusNotFound, "bulk job not found"
	case isTooLarge:
		status = http.StatusRequestEntityTooLarge
		message = fmt.Sprintf("request body exceeds %d bytes", bodyLimit.Limit)
	case isConflict:
		status, message = http.StatusConflict, "record has an active task"
		taskID = &conflict.TaskID
	case isValidation:
		status, message = http.StatusBadRequest, validation.Message
	case errors.Is(err, context.DeadlineExceeded):
		status, message = http.StatusGatewayTimeout, "request timed out"
	case errors.Is(err, context.Canceled):
		status, message = http.StatusServiceUnavailable, "request canceled"
	case retryable.IsRetryable(err):
		status, message = http.StatusServiceUnavailable, "database unavailable"
		h.logger.ErrorCtx(r.Context(), "request failed", logx.Error(err))
	default:
		h.logger.ErrorCtx(r.Context(), "request failed", logx.Error(err))
	}
	h.writeJSON(
		w,
		r,
		status,
		oapi.ErrorResponse{Error: message, TaskID: taskID},
	)
}

func (h *handler) writeJSON(
	w http.ResponseWriter,
	r *http.Request,
	status int,
	value oapi.ErrorResponse,
) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		h.logger.ErrorCtx(r.Context(), "write response failed", logx.Error(err))
	}
}
