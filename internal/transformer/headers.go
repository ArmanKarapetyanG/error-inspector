package transformer

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

func transformHeaders(ctx context.Context, headers []domain.Header, source string) ([]domain.Header, error) {
	input := make(map[string]any, len(headers))
	for _, header := range headers {
		if header.Value == nil || !utf8.ValidString(header.Key) || !utf8.Valid(header.Value) {
			return nil, invalidExpression("headers", "header names and values must be UTF-8 strings")
		}
		if _, exists := input[header.Key]; exists {
			return nil, invalidExpression("headers", "duplicate header names cannot be transformed as an object")
		}
		input[header.Key] = string(header.Value)
	}
	output, err := evaluateExpression(ctx, source, "headers", input)
	if err != nil {
		return nil, err
	}

	var values map[string]json.RawMessage
	if err = json.Unmarshal(output, &values); err != nil || values == nil {
		return nil, invalidExpression("headers", "expression must return an object")
	}
	transformed := make([]domain.Header, 0, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		value := values[key]
		var str *string
		if json.Unmarshal(value, &str) == nil && str != nil {
			value = []byte(*str)
		}
		transformed = append(transformed, domain.Header{Key: key, Value: value})
	}

	return transformed, nil
}
