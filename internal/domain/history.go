package domain

import "time"

type HistoryKind string

const (
	HistoryKindAction   HistoryKind = "action"
	HistoryKindRequest  HistoryKind = "request"
	HistoryKindRiver    HistoryKind = "river"
	HistoryKindActivity HistoryKind = "activity"
)

type HistoryAction string

const (
	HistoryActionResend    HistoryAction = "resend"
	HistoryActionProcessOK HistoryAction = "process_ok"
	HistoryActionRevert    HistoryAction = "revert"
)

type HistoryFilter struct {
	Kind        HistoryKind
	Actor       string
	Action      HistoryAction
	RecordID    string
	CreatedFrom *time.Time
	CreatedTo   *time.Time
	Before      string
	Limit       int
}

// ActivityCursor identifies a row in the combined, newest-first feed.
type ActivityCursor struct {
	At time.Time
	ID string
}

type RiverHistoryEvent struct {
	JobID   string
	Event   string
	Attempt *int
}

type HistoryPage struct {
	Items      []HistoryEntry
	NextCursor string
}

type HistoryEntry struct {
	River          *RiverHistoryEvent
	ID             string
	Kind           HistoryKind
	Actor          string
	Action         HistoryAction
	RecordID       string
	ServiceName    string
	Topic          string
	Cause          string
	FromStatus     Status
	ToStatus       Status
	Successful     bool
	TaskID         string
	JobID          string
	Status         TaskStatus
	CreatedAt      time.Time
	UpdatedAt      time.Time
	Filter         RecordFilter
	Transformer    Transformer
	LastError      string
	MatchedCount   int64
	ScheduledCount int64
	ProcessedCount int64
	FailedCount    int64
	SkippedCount   int64
	PendingCount   int64
}
