//go:build integration

package helper

import (
	"context"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	kafkaadapter "github.com/ArmanKarapetyanG/error-inspector/internal/adapters/kafka"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/tracing"
	assertx "github.com/ArmanKarapetyanG/error-inspector/test/infra/utils"
)

const retryTopicPartitions = 3

// CheckResentMessages checks the complete output set independently of partition ordering.
func (b *DLQBatch) CheckResentMessages(ctx context.Context) {
	b.s.Helper()
	b.CheckKafkaMessages(ctx, b.Matching)
}

// CheckKafkaMessages compares retry-topic output against the specified wire messages.
func (b *DLQBatch) CheckKafkaMessages(ctx context.Context, expected []Message) {
	b.s.Helper()

	pending := make(map[string][]domain.ErrorRecord, len(expected))
	for _, message := range expected {
		key := string(message.Record.Key)
		pending[key] = append(pending[key], message.Record)
	}
	for len(pending) > 0 {
		fetches := b.consumer.PollRecords(ctx, len(pending))
		require.NoError(b.s, fetches.Err(), "consume resend output; %d records missing", len(pending))
		for actual := range fetches.RecordsAll() {
			key := string(actual.Key)
			record, exists := pending[key]
			require.True(
				b.s,
				exists,
				"unexpected or duplicate Kafka key %q",
				key,
			)
			b.checkResentMessage(record[0], actual)
			if len(record) == 1 {
				delete(pending, key)
			} else {
				pending[key] = record[1:]
			}
		}
	}
	b.checkKafkaRecordCount(ctx, int64(len(expected)))
}

// CheckNoKafkaRecords verifies every partition stays empty during an interval after completion.
func (b *DLQBatch) CheckNoKafkaRecords(ctx context.Context) {
	b.s.Helper()

	b.checkKafkaRecordCount(ctx, 0)
}

func (b *DLQBatch) prepareKafka(ctx context.Context) {
	b.s.Helper()

	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic = b.retryTopic
	topic.NumPartitions = retryTopicPartitions
	topic.ReplicationFactor = 1
	request := kmsg.NewPtrCreateTopicsRequest()
	request.Topics = []kmsg.CreateTopicsRequestTopic{topic}
	response, err := request.RequestWith(ctx, b.s.Producer)
	require.NoError(b.s, err, "create retry topic")
	require.Len(b.s, response.Topics, 1)
	require.NoError(b.s, kerr.ErrorForCode(response.Topics[0].ErrorCode), "create retry topic")
	b.s.Cleanup(func() {
		// A timeout does not cancel durable tasks on an externally managed stack.
		if b.s.Failed() {
			b.s.Logf("keeping retry topic %s for diagnostics and unfinished tasks", b.retryTopic)
			return
		}
		b.deleteRetryTopic()
	})
	b.consumer = b.s.NewKafkaClient(
		kgo.ConsumeTopics(b.retryTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
}

func (b *DLQBatch) deleteRetryTopic() {
	b.s.Helper()

	const timeout = 5 * time.Second

	// testing.T.Context is already canceled when cleanup runs.
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	topic := kmsg.NewDeleteTopicsRequestTopic()
	topic.Topic = &b.retryTopic
	request := kmsg.NewPtrDeleteTopicsRequest()
	request.TopicNames = []string{b.retryTopic}
	request.Topics = []kmsg.DeleteTopicsRequestTopic{topic}
	request.TimeoutMillis = int32(timeout.Milliseconds())
	response, err := request.RequestWith(ctx, b.s.Producer)
	require.NoError(b.s, err, "delete retry topic")
	require.Len(b.s, response.Topics, 1)
	require.NoError(b.s, kerr.ErrorForCode(response.Topics[0].ErrorCode), "delete retry topic")
}

func (b *DLQBatch) checkResentMessage(expected domain.ErrorRecord, actual *kgo.Record) {
	b.s.Helper()

	type message struct {
		Topic   string
		Key     []byte
		Value   []byte
		Headers []domain.Header
	}
	want := message{
		Topic:   expected.RetryTopic,
		Key:     expected.Key,
		Value:   expected.Payload,
		Headers: make([]domain.Header, 0, len(expected.Headers)),
	}
	for _, header := range expected.Headers {
		switch header.Key {
		case kafkaadapter.FailOpHeaderKey, "error", "retrying":
			continue
		case tracing.HeaderTraceParent, tracing.HeaderTraceState:
			continue
		}
		want.Headers = append(want.Headers, header)
	}
	got := message{
		Topic:   actual.Topic,
		Key:     actual.Key,
		Value:   actual.Value,
		Headers: make([]domain.Header, 0, len(actual.Headers)),
	}
	for _, header := range actual.Headers {
		switch header.Key {
		case kafkaadapter.FailOpHeaderKey, "error", "retrying":
			b.s.Errorf("resend retained DLQ header %q for key %q", header.Key, actual.Key)
		case tracing.HeaderTraceParent, tracing.HeaderTraceState:
			continue
		}
		got.Headers = append(got.Headers, domain.Header{Key: header.Key, Value: header.Value})
	}
	assertx.Equal(b.s, want, got)
}

func (b *DLQBatch) checkKafkaRecordCount(ctx context.Context, expected int64) {
	b.s.Helper()

	const (
		observationTime = time.Second
		pollInterval    = 100 * time.Millisecond
	)

	deadline := time.NewTimer(observationTime)
	defer deadline.Stop()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		require.Equal(
			b.s,
			expected,
			b.kafkaRecordCount(ctx),
			"unexpected output count in %s",
			b.retryTopic,
		)
		select {
		case <-ctx.Done():
			require.NoError(b.s, ctx.Err(), "test ended before the Kafka observation interval completed")
		case <-deadline.C:
			require.NoError(b.s, ctx.Err(), "test ended before the Kafka observation interval completed")
			return
		case <-ticker.C:
		}
	}
}

func (b *DLQBatch) kafkaRecordCount(ctx context.Context) int64 {
	b.s.Helper()

	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = b.retryTopic
	for partition := range retryTopicPartitions {
		entry := kmsg.NewListOffsetsRequestTopicPartition()
		entry.Partition = int32(partition)
		entry.Timestamp = -1 // Kafka's latest offset.
		topic.Partitions = append(topic.Partitions, entry)
	}
	request := kmsg.NewPtrListOffsetsRequest()
	request.Topics = []kmsg.ListOffsetsRequestTopic{topic}
	partitions := make(map[int32]bool, retryTopicPartitions)
	var total int64
	for _, shard := range b.s.Producer.RequestSharded(ctx, request) {
		require.NoError(b.s, shard.Err, "read retry topic end offsets")
		response, ok := shard.Resp.(*kmsg.ListOffsetsResponse)
		require.True(
			b.s,
			ok,
			"unexpected ListOffsets response %T",
			shard.Resp,
		)
		for _, result := range response.Topics {
			require.Equal(b.s, b.retryTopic, result.Topic)
			for _, partition := range result.Partitions {
				require.NoError(
					b.s,
					kerr.ErrorForCode(partition.ErrorCode),
					"read partition %d",
					partition.Partition,
				)
				require.GreaterOrEqual(b.s, partition.Partition, int32(0))
				require.Less(b.s, partition.Partition, int32(retryTopicPartitions))
				require.False(b.s, partitions[partition.Partition], "duplicate partition response")
				require.GreaterOrEqual(b.s, partition.Offset, int64(0))
				partitions[partition.Partition] = true
				total += partition.Offset
			}
		}
	}
	require.Len(
		b.s,
		partitions,
		retryTopicPartitions,
		"missing partition offsets",
	)

	// The topic is unique to this test, so every partition starts at offset zero.
	return total
}
