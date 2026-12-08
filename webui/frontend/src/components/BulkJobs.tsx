import { Layers } from 'lucide-react';
import { ActivityGroup } from './ActivityGroup';
import { isBulkJobActive, type TrackedBulkJob } from '../hooks/useBulkJobs';
import { formatDateTime } from '../lib/format';

interface BulkJobsProps {
  jobs: TrackedBulkJob[];
  onDismiss: (id: string) => void;
}

export function BulkJobs({ jobs, onDismiss }: BulkJobsProps) {
  if (jobs.length === 0) return null;
  return (
    <ActivityGroup name="Bulk jobs" icon={Layers} items={jobs}>
      {jobs.map((tracked) => {
        const { job } = tracked;
        const label = tracked.unavailable
          ? 'Unavailable'
          : tracked.status === 'pending'
            ? 'Queued'
            : tracked.status === 'in_progress'
              ? 'In progress'
              : tracked.status === 'done'
                ? 'Completed'
                : 'Failed';
        const counts = job
          ? ([
              ['Matched', job.matched_count],
              ['Scheduled', job.scheduled_count],
              [job.type === 'resend' ? 'Resent' : 'Processed', job.processed_count],
              ['Failed', job.failed_count],
              ['Skipped', job.skipped_count],
              ['Pending', job.pending_count],
            ] as const)
          : [];
        return (
          <article key={tracked.id} className="space-y-3 border-b border-line p-4 last:border-b-0">
            <div className="flex flex-wrap items-start justify-between gap-2 text-sm">
              <div className="min-w-0">
                <p className="job-title">
                  {tracked.type === 'resend' ? 'Async Resend' : 'Mark OK'}{' '}
                  <span
                    role="status"
                    className={`outcome outcome-${tracked.unavailable || tracked.status === 'failed' ? 'failed' : tracked.status === 'done' ? 'complete' : 'waiting'}`}
                  >
                    {label}
                  </span>
                </p>
                <p className="mt-1 break-all text-xs text-muted">Job {tracked.id}</p>
              </div>
              {!isBulkJobActive(tracked) && (
                <button
                  type="button"
                  onClick={() => onDismiss(tracked.id)}
                  className="btn min-h-8 px-2 text-xs"
                >
                  Dismiss
                </button>
              )}
            </div>
            {job ? (
              <>
                <dl className="count-strip">
                  {counts.map(([name, count]) => (
                    <div key={name}>
                      <dt>{name}</dt>
                      <dd>{count.toLocaleString()}</dd>
                    </div>
                  ))}
                </dl>
                <p className="text-xs text-muted">
                  {job.scan_complete ? 'Selection complete.' : 'Selecting matching records.'}{' '}
                  Updated {formatDateTime(job.updated_at)}. Active record actions are counted as
                  skipped.
                  {job.type === 'process_ok' && ' Records already OK are also skipped.'}
                </p>
                <details className="text-xs">
                  <summary className="cursor-pointer font-bold focus:bg-panel focus:outline-none">
                    Applied filters
                  </summary>
                  <dl className="mt-2 grid grid-cols-[auto_minmax(0,1fr)] gap-x-4 gap-y-1">
                    {Object.entries(job.filter)
                      .filter(([, value]) => value !== undefined && value !== null)
                      .map(([name, value]) => (
                        <div key={name} className="contents">
                          <dt className="text-muted">{name.replaceAll('_', ' ')}</dt>
                          <dd className="break-words">{value === '' ? '(empty)' : value}</dd>
                        </div>
                      ))}
                    {Object.keys(job.filter).length === 0 && (
                      <div className="col-span-2">All records</div>
                    )}
                  </dl>
                </details>
              </>
            ) : (
              <p className="text-xs text-muted">Reading server progress…</p>
            )}
            {(tracked.pollError || job?.last_error) && (
              <p role="alert" className="break-words border border-line bg-danger/5 p-2 text-sm">
                {tracked.pollError || job?.last_error}
              </p>
            )}
          </article>
        );
      })}
    </ActivityGroup>
  );
}
