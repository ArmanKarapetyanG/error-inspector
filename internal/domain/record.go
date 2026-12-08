package domain

import "time"

type Status string

const (
	StatusPending   Status = "pending"
	StatusProcessed Status = "processed"
	StatusResent    Status = "resent"
)

// RecordSort identifies a sortable field in the records list.
type RecordSort string

const (
	RecordSortCreatedAt   RecordSort = "created_at"
	RecordSortServiceName RecordSort = "service_name"
)

// SortOrder controls the direction of the selected sort field.
type SortOrder string

const (
	SortOrderAsc  SortOrder = "asc"
	SortOrderDesc SortOrder = "desc"
)

// ErrorRecord contains the original destination and the physical DLQ coordinates.
// Transport adapters own serialization; the domain treats Payload as opaque bytes.
type ErrorRecord struct {
	ID           string
	Topic        string
	DLQTopic     string
	Partition    int
	Offset       int64
	Payload      []byte
	Key          []byte
	Headers      []Header
	SourceGroup  string
	RetryTopic   string
	ServiceName  string
	ErrorDetails string
	Status       Status
	CreatedAt    time.Time
}

// Header preserves order and duplicate names.
type Header struct {
	Key   string
	Value []byte
}

// ListFilter selects a bounded page. Empty sorting defaults to newest records first.
type ListFilter struct {
	RecordFilter
	Limit     int
	Offset    int
	SortBy    RecordSort
	SortOrder SortOrder
}

type ServiceCauseCount struct {
	ServiceName string
	Cause       string
	Count       int64
}

type RecordSummary struct {
	Total      int64
	GroupCount int64
	Groups     []ServiceCauseCount
}

type NotFoundError struct {
	ID string
}

// ValidationError carries a safe explanation of invalid application input.
type ValidationError struct {
	Message string
}

func (e *NotFoundError) Error() string {
	return "record not found"
}

func (e *ValidationError) Error() string {
	return e.Message
}
