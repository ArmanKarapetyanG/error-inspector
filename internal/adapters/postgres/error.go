package postgres

import (
	"errors"
	"fmt"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/retryable"
)

// handleError classifies storage failures. Domain conflicts pass through;
// lost connections, server restarts and aborted transactions are marked
// retryable so River and the HTTP layer can tell them from permanent errors.
func (r *Repository) handleError(err error) error {
	if err == nil || retryable.IsRetryable(err) {
		return err
	}
	if _, ok := errors.AsType[*domain.TaskConflictError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return retryable.New(err)
	}
	pgError, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return err
	}
	if pgError.Code == pgerrcode.UniqueViolation && pgError.ConstraintName == "async_tasks_record_id_key" {
		return fmt.Errorf("%w: %w", &domain.TaskConflictError{}, err)
	}
	switch pgError.Code {
	case pgerrcode.AdminShutdown, pgerrcode.CrashShutdown, pgerrcode.CannotConnectNow,
		pgerrcode.SerializationFailure, pgerrcode.DeadlockDetected:
		return retryable.New(err)
	}

	return err
}
