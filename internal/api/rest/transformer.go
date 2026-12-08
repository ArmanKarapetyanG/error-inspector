package rest

import (
	"github.com/samber/lo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

func fromAPITransformer(value *oapi.Transformer) domain.Transformer {
	if value == nil {
		return domain.Transformer{}
	}

	return domain.Transformer{
		Payload: lo.FromPtr(value.Payload),
		Headers: lo.FromPtr(value.Headers),
	}
}

func toAPITransformer(value domain.Transformer) *oapi.Transformer {
	if value.Payload == "" && value.Headers == "" {
		return nil
	}

	return &oapi.Transformer{
		Payload: lo.EmptyableToPtr(value.Payload),
		Headers: lo.EmptyableToPtr(value.Headers),
	}
}
