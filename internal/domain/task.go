package domain

import "time"

type TaskType string

const (
	TaskTypeResend    TaskType = "resend"
	TaskTypeProcessOK TaskType = "process_ok"
)

type TaskStatus string

const (
	TaskStatusPending    TaskStatus = "pending"
	TaskStatusInProgress TaskStatus = "in_progress"
	TaskStatusDone       TaskStatus = "done"
	TaskStatusFailed     TaskStatus = "failed"
)

type AsyncTask struct {
	Actor         string
	BulkJobID     string
	ID            string
	RecordID      string
	Type          TaskType
	Status        TaskStatus
	Transformer   Transformer
	CreatedAt     time.Time
	UpdatedAt     time.Time
	NextAttemptAt time.Time
	Attempts      int
	LastError     string
	// River can reuse an attempt number after a soft stop. The claim also carries its start time.
	RiverAttemptedAt *time.Time
}

type TaskConflictError struct {
	TaskID string
}

type TaskNotFoundError struct {
	ID string
}

// Terminal reports whether work has finished or exhausted its attempts.
func (s TaskStatus) Terminal() bool {
	return s == TaskStatusDone || s == TaskStatusFailed
}

func (t AsyncTask) ValidateCompletion(status Status) error {
	resend := t.Type == TaskTypeResend && status == StatusResent
	markOK := t.Type == TaskTypeProcessOK && status == StatusProcessed
	if resend || markOK {
		return nil
	}

	return &ValidationError{Message: "task type does not match record status"}
}

func (e *TaskConflictError) Error() string {
	return "record has an active task"
}

func (e *TaskNotFoundError) Error() string {
	return "task not found"
}
