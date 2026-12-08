package domain

import "time"

type BulkJob struct {
	Actor          string
	ID             string
	Type           TaskType
	Status         TaskStatus
	Filter         RecordFilter
	Transformer    Transformer
	CreatedAt      time.Time
	UpdatedAt      time.Time
	MatchedCount   int64
	ScheduledCount int64
	ProcessedCount int64
	FailedCount    int64
	SkippedCount   int64
	PendingCount   int64
	ScanComplete   bool
	LastError      string
}

type BulkJobNotFoundError struct {
	ID string
}

// RecordBatch advances the selection counters after one locked batch.
func (j *BulkJob) RecordBatch(matched int, scheduled int64, scanComplete bool) {
	j.MatchedCount += int64(matched)
	j.ScheduledCount += scheduled
	j.SkippedCount += int64(matched) - scheduled
	j.ScanComplete = scanComplete
	j.Status = TaskStatusInProgress

	if j.Type != TaskTypeProcessOK {
		j.PendingCount += scheduled
		return
	}
	j.ProcessedCount += scheduled
	if j.ScanComplete {
		j.Status = TaskStatusDone
	}
}

// ReconcileDeliveries derives resend progress from the current child tasks.
// A terminal queue failure keeps its cause when delivery counts change.
func (j *BulkJob) ReconcileDeliveries(counts map[TaskStatus]int64) {
	j.ProcessedCount = counts[TaskStatusDone]
	j.FailedCount = counts[TaskStatusFailed]
	j.PendingCount = counts[TaskStatusPending] + counts[TaskStatusInProgress]
	if !j.ScanComplete || j.PendingCount > 0 || j.Status == TaskStatusFailed {
		return
	}
	if j.FailedCount > 0 {
		j.Status = TaskStatusFailed
		j.LastError = "some resend tasks failed"

		return
	}
	j.Status = TaskStatusDone
}

func (e *BulkJobNotFoundError) Error() string {
	return "bulk job not found"
}
