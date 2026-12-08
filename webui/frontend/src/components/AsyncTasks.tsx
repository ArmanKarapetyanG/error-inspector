import { Activity } from 'lucide-react';
import { ActivityGroup } from './ActivityGroup';
import { isTaskActive, type TrackedTask } from '../hooks/useAsyncTasks';
import { formatDateTime } from '../lib/format';

interface AsyncTasksProps {
  tasks: TrackedTask[];
  onDismiss: (id: string) => void;
}

export function AsyncTasks({ tasks, onDismiss }: AsyncTasksProps) {
  if (tasks.length === 0) return null;

  return (
    <ActivityGroup name="Background tasks" icon={Activity} items={tasks}>
      <ul className="divide-y divide-line">
        {tasks.map((task) => (
          <li
            key={task.id}
            className="flex flex-wrap items-start justify-between gap-2 px-4 py-3 text-sm"
          >
            <div className="min-w-0 flex-1">
              <p className="flex flex-wrap items-center gap-2">
                <span className="font-bold">
                  {task.type === 'resend'
                    ? 'Resend'
                    : task.type === 'process_ok'
                      ? 'Mark OK'
                      : 'Action'}
                </span>
                <span
                  role="status"
                  className={`outcome outcome-${task.unavailable || task.status === 'failed' ? 'failed' : task.status === 'done' ? 'complete' : 'waiting'}`}
                >
                  {task.unavailable
                    ? 'Unavailable'
                    : task.status === 'pending'
                      ? task.attempts > 0
                        ? 'Waiting to retry'
                        : 'Queued'
                      : task.status === 'in_progress'
                        ? 'In progress'
                        : task.status}
                </span>
                <span className="text-xs text-muted">Attempts: {task.attempts}</span>
              </p>
              <p className="mt-1 break-all text-xs">
                Record: {task.record_id} · Task: {task.id}
              </p>
              {task.last_error && <p className="mt-1 break-words text-xs">{task.last_error}</p>}
              {task.status === 'pending' && task.attempts > 0 && task.next_attempt_at && (
                <p className="mt-1 text-xs text-muted">
                  Next attempt: {formatDateTime(task.next_attempt_at)}
                </p>
              )}
              {task.pollError && (
                <p role="alert" className="mt-1 break-words text-xs text-danger">
                  {task.pollError}
                  {!task.unavailable && ' Retrying status check…'}
                </p>
              )}
            </div>
            {!isTaskActive(task) && (
              <button
                type="button"
                onClick={() => onDismiss(task.id)}
                aria-label={`Dismiss task ${task.id}`}
                className="btn min-h-8 px-2 text-xs"
              >
                Dismiss
              </button>
            )}
          </li>
        ))}
      </ul>
    </ActivityGroup>
  );
}
