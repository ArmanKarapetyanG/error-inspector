// Package jobs defines the durable River payloads shared by the API and workers.
package jobs

import (
	"github.com/riverqueue/river"

	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
)

const BulkQueue = "bulk"

type Task struct {
	ID string `json:"id"`
}

func (Task) Kind() string { return "inspector_task" }

func NewTask(id string, taskType domain.TaskType) river.InsertManyParams {
	return river.InsertManyParams{
		Args:       Task{ID: id},
		InsertOpts: &river.InsertOpts{Queue: string(taskType)},
	}
}

type Bulk struct {
	ID string `json:"id"`
}

func (Bulk) Kind() string { return "inspector_bulk" }

func (Bulk) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: BulkQueue} }
