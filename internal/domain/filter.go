package domain

import (
	"encoding/json"
	"fmt"
	"time"
)

type RecordFilter struct {
	Status        Status
	ServiceName   *string
	Topic         string
	RecordID      string
	OperationID   string
	CauseContains string
	DataContains  string
	CauseExact    *string
	CreatedFrom   *time.Time
	CreatedTo     *time.Time
}

type storedRecordFilter struct {
	Status        Status     `json:"status,omitempty"`
	ServiceName   *string    `json:"service_name,omitempty"`
	Topic         string     `json:"topic,omitempty"`
	RecordID      string     `json:"record_id,omitempty"`
	OperationID   string     `json:"operation_id,omitempty"`
	CauseContains string     `json:"cause_contains,omitempty"`
	DataContains  string     `json:"data_contains,omitempty"`
	CauseExact    *string    `json:"cause_exact,omitempty"`
	CreatedFrom   *time.Time `json:"created_from,omitempty"`
	CreatedTo     *time.Time `json:"created_to,omitempty"`
}

// ToStore encodes the JSON representation used by bulk jobs and their audit history.
func (f RecordFilter) ToStore() (json.RawMessage, error) {
	data, err := json.Marshal(storedRecordFilter(f))
	if err != nil {
		return nil, fmt.Errorf("encode bulk filter: %w", err)
	}

	return data, nil
}

// RecordFilterFromStore decodes a previously stored bulk filter.
func RecordFilterFromStore(data []byte) (RecordFilter, error) {
	var filter storedRecordFilter
	if err := json.Unmarshal(data, &filter); err != nil {
		return RecordFilter{}, fmt.Errorf("decode bulk filter: %w", err)
	}

	return RecordFilter(filter), nil
}
