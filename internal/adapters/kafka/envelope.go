package kafka

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/samber/lo"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

// decodeRecord copies the wire bytes: franz-go reuses fetch buffers after the handler returns.
func decodeRecord(message *kgo.Record) domain.ErrorRecord {
	record := domain.ErrorRecord{
		DLQTopic:  message.Topic,
		Partition: int(message.Partition),
		Offset:    message.Offset,
		Payload:   bytes.Clone(message.Value),
		Key:       bytes.Clone(message.Key),
		Headers: lo.Map(message.Headers, func(header kgo.RecordHeader, _ int) domain.Header {
			return domain.Header{Key: header.Key, Value: bytes.Clone(header.Value)}
		}),
		CreatedAt: message.Timestamp,
	}

	// Some consumer error paths publish no fail_op at all. Metadata
	// enriches the stored message; its absence must never prevent ingestion.
	failure, err := failureMetadata(message.Headers)
	if err != nil {
		record.ErrorDetails = fmt.Sprintf("fail_op metadata unavailable: %v", err)

		return record
	}
	record.Topic = failure.OriginTopic
	record.SourceGroup = failure.OriginGroupID
	record.RetryTopic = failure.OriginRetryTopic
	record.ServiceName = failure.ServiceName
	record.ErrorDetails = failure.Cause

	return record
}

func failureMetadata(headers []kgo.RecordHeader) (FailOpHeader, error) {
	header, found := lo.Find(headers, func(header kgo.RecordHeader) bool {
		return header.Key == FailOpHeaderKey
	})
	if !found {
		return FailOpHeader{}, errFailOpHeaderNotFound
	}
	var failure FailOpHeader
	err := json.Unmarshal(header.Value, &failure)

	return failure, err
}
