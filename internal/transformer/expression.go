package transformer

import (
	"context"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/xiatechs/jsonata-go"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

func validateExpression(source, label string) error {
	if strings.TrimSpace(source) == "" {
		return nil
	}
	// Expressions are persisted in PostgreSQL text columns.
	if !utf8.ValidString(source) || strings.ContainsRune(source, 0) {
		return invalidExpression(label, "expression must be valid UTF-8 without null characters")
	}
	if _, err := jsonata.Compile(source); err != nil {
		return invalidExpression(label, err.Error())
	}

	return nil
}

func evaluateExpression(ctx context.Context, source, label string, input any) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	expr, err := jsonata.Compile(source)
	if err != nil {
		return nil, invalidExpression(label, err.Error())
	}
	output, err := expr.Eval(input)
	if err != nil {
		return nil, invalidExpression(label, err.Error())
	}
	data, err := json.Marshal(output)
	if err != nil {
		return nil, invalidExpression(label, err.Error())
	}
	// JSONata runs synchronously. A transform that exhausted the job deadline is terminal.
	if ctx.Err() == context.DeadlineExceeded {
		return nil, invalidExpression(label, "evaluation exceeded the task deadline")
	}

	return data, ctx.Err()
}

// The JSONata parser and built-ins can panic on user expressions.
func catchJSONataPanic(err *error) {
	if recover() != nil {
		*err = &domain.ValidationError{Message: "JSONata expression failed"}
	}
}

func invalidExpression(label, message string) error {
	// River stores evaluation errors in JSONB, which rejects embedded NUL.
	message = strings.ReplaceAll(strings.ToValidUTF8(message, "\uFFFD"), "\x00", "\uFFFD")

	return &domain.ValidationError{Message: "transformer " + label + ": " + message}
}
