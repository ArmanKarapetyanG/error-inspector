//go:build integration

// Package utils provides assertions shared by isolation helpers.
package utils

import (
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
)

// Equal compares complete values and reports a field-level diff.
// Fields are ignored only when explicitly excluded by opts.
func Equal(t assert.TestingT, expected, actual any, opts ...cmp.Option) bool {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	if diff := cmp.Diff(expected, actual, opts...); diff != "" {
		return assert.Fail(t, "values differ (-expected +actual):\n"+diff)
	}

	return true
}
