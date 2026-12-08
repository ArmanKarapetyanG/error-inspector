// Package retryable marks errors that a caller may safely attempt again.
package retryable

import "errors"

type retryableError struct {
	err error
}

func (e *retryableError) Error() string { return e.err.Error() }
func (e *retryableError) Unwrap() error { return e.err }

// New wraps err so IsRetryable reports true for it and for errors wrapping it.
func New(err error) error {
	if err == nil {
		return nil
	}

	return &retryableError{err: err}
}

// IsRetryable reports whether any error in err's chain was marked with New.
func IsRetryable(err error) bool {
	_, ok := errors.AsType[*retryableError](err)
	return ok
}
