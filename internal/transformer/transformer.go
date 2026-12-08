package transformer

import (
	"context"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

// Evaluator applies optional JSONata expressions to the outgoing Kafka record.
type Evaluator struct{}

func (Evaluator) Validate(expressions domain.Transformer) (err error) {
	defer catchJSONataPanic(&err)
	if err = validateExpression(expressions.Payload, "payload"); err != nil {
		return err
	}

	return validateExpression(expressions.Headers, "headers")
}

func (Evaluator) Apply(
	ctx context.Context, record domain.ErrorRecord, expressions domain.Transformer,
) (result domain.ErrorRecord, err error) {
	defer catchJSONataPanic(&err)
	if err = ctx.Err(); err != nil {
		return domain.ErrorRecord{}, err
	}
	if strings.TrimSpace(expressions.Payload) != "" {
		if !utf8.Valid(record.Payload) {
			return domain.ErrorRecord{}, invalidExpression("payload", "input must be valid UTF-8 JSON")
		}
		var input any
		if err = json.Unmarshal(record.Payload, &input); err != nil {
			return domain.ErrorRecord{}, invalidExpression("payload", err.Error())
		}
		record.Payload, err = evaluateExpression(ctx, expressions.Payload, "payload", input)
		if err != nil {
			return domain.ErrorRecord{}, err
		}
	}
	if strings.TrimSpace(expressions.Headers) != "" {
		record.Headers, err = transformHeaders(ctx, record.Headers, expressions.Headers)
		if err != nil {
			return domain.ErrorRecord{}, err
		}
	}

	return record, nil
}
