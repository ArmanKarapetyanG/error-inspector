package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

type durableHandler struct {
	sink              ErrorHandler
	logger            *logx.Logger
	processingTimeout time.Duration
	errorBackoff      time.Duration
}

// Handle retries storage within one processing window. On timeout, the consumer
// rewinds the record and releases the rebalance gate before another attempt.
func (h *durableHandler) Handle(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, h.processingTimeout)
	defer cancel()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := h.store(ctx, record)
		if err == nil {
			// Cancellation can race with a successful save. The consumer can rewind
			// because the repository deduplicates replayed records.
			return ctx.Err()
		}
		h.logger.ErrorCtx(ctx, "store dead-letter record",
			logx.String("topic", record.Topic),
			logx.Int("partition", int(record.Partition)),
			logx.Int64("offset", record.Offset),
			logx.Error(err),
		)
		select {
		case <-ctx.Done():
		case <-time.After(h.errorBackoff):
		}
	}
}

// store makes one attempt. A panic is recovered inside the retry loop so it
// cannot unwind past the consumer and advance the offset.
func (h *durableHandler) store(ctx context.Context, record *kgo.Record) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic while storing record: %v", recovered)
		}
	}()

	return h.sink.HandleNewError(ctx, decodeRecord(record))
}
