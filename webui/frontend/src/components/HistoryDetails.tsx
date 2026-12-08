import {
  ArrowRight,
  ArrowUpRight,
  Check,
  CheckCheck,
  CircleAlert,
  Clock3,
  History,
  RotateCcw,
  Send,
  Workflow,
} from 'lucide-react';
import { formatDateTime } from '../lib/format';
import type { HistoryAction, HistoryEntry } from '../types/api';
import { CopyValue, InspectorDrawer } from './InspectorDrawer';

interface HistoryDetailsProps {
  entry: HistoryEntry;
  onClose: () => void;
  onInspectRecord: (recordID: string) => void;
}

export function historyActionLabel(action: HistoryAction): string {
  return { resend: 'Resend', process_ok: 'Mark OK', revert: 'Revert' }[action];
}

export function HistoryActionIcon({ entry }: { entry: HistoryEntry }) {
  const Icon =
    entry.kind === 'river'
      ? Workflow
      : { resend: Send, process_ok: CheckCheck, revert: RotateCcw }[entry.action];
  return (
    <span className={`action-icon action-${entry.action}`}>
      <Icon size={16} aria-hidden="true" />
    </span>
  );
}

const outcomes = {
  applied: ['Applied', 'complete'],
  failed: ['Failed', 'failed'],
  pending: ['Queued', 'waiting'],
  in_progress: ['In progress', 'waiting'],
  done: ['Completed', 'complete'],
  enqueued: ['Enqueued', 'waiting'],
  started: ['Started', 'waiting'],
  attempt_error: ['Attempt error', 'failed'],
  completed: ['Completed', 'complete'],
  cancelled: ['Cancelled', 'failed'],
  discarded: ['Discarded', 'failed'],
} as const;

export function HistoryOutcome({ entry }: { entry: HistoryEntry }) {
  let outcome: keyof typeof outcomes;
  switch (entry.kind) {
    case 'river':
      outcome = entry.river.event;
      break;
    case 'action':
      outcome = entry.successful ? 'applied' : 'failed';
      break;
    case 'request':
      if (!entry.status) return <span className="outcome text-muted">Status unavailable</span>;
      outcome = entry.status;
      break;
  }
  const [label, tone] = outcomes[outcome];
  const Icon = { failed: CircleAlert, complete: Check, waiting: Clock3 }[tone];
  return (
    <span className={`outcome outcome-${tone}`}>
      <Icon size={12} aria-hidden="true" />
      {label}
    </span>
  );
}

export function HistoryDetails({ entry, onClose, onInspectRecord }: HistoryDetailsProps) {
  const context = { action: 'DLQ action', request: 'Async request', river: 'River event' }[
    entry.kind
  ];
  const identifiers = [
    ['Record ID', entry.record_id],
    ['Task ID', entry.task_id],
    ['Job ID', entry.job_id],
  ].filter(([, id]) => id);
  return (
    <InspectorDrawer
      title={historyActionLabel(entry.action)}
      context={`History / ${context}`}
      icon={entry.kind === 'river' ? Workflow : History}
      status={<HistoryOutcome entry={entry} />}
      closeLabel="Close history details"
      onClose={onClose}
      footer={
        entry.record_id && (
          <button
            type="button"
            className="btn btn-primary"
            onClick={() => {
              onClose();
              onInspectRecord(entry.record_id);
            }}
          >
            Inspect record <ArrowUpRight size={15} />
          </button>
        )
      }
    >
      <section className="drawer-section">
        {entry.kind === 'action' && (
          <div className="status-route">
            <span>Status change</span>
            <strong>{entry.from_status || '—'}</strong>
            <ArrowRight size={14} aria-label="to" />
            <strong>{entry.to_status || '—'}</strong>
          </div>
        )}
        {entry.kind === 'request' && entry.job_id && (
          <dl className="count-strip">
            {(
              [
                ['Matched', entry.matched_count],
                ['Completed', entry.processed_count],
                ['Failed', entry.failed_count],
                ['Pending', entry.pending_count],
              ] as const
            ).map(([name, count]) => (
              <div key={name}>
                <dt>{name}</dt>
                <dd>{(count ?? 0).toLocaleString()}</dd>
              </div>
            ))}
          </dl>
        )}
        {entry.last_error && (
          <div className="error-excerpt">
            <h3>{entry.kind === 'river' ? 'Attempt error' : 'Action error'}</h3>
            <p>{entry.last_error}</p>
          </div>
        )}
        {entry.cause && (
          <div className="error-excerpt">
            <h3>Original error</h3>
            <p>{entry.cause}</p>
          </div>
        )}
        <dl className="detail-fields">
          {entry.kind === 'river' && (
            <>
              <dt>River job</dt>
              <dd>
                <a
                  className="inline-flex items-center gap-1 text-accent underline"
                  href={`/river/jobs/${encodeURIComponent(entry.river.job_id)}`}
                  target="_blank"
                  rel="noreferrer"
                >
                  #{entry.river.job_id} <ArrowUpRight size={13} aria-label="Open in River UI" />
                </a>
              </dd>
              {entry.river.attempt != null && (
                <>
                  <dt>Attempt</dt>
                  <dd>{entry.river.attempt}</dd>
                </>
              )}
            </>
          )}
          {entry.service_name && (
            <>
              <dt>Service</dt>
              <dd>{entry.service_name}</dd>
            </>
          )}
          {entry.topic && (
            <>
              <dt>Topic</dt>
              <dd>{entry.topic}</dd>
            </>
          )}
          {identifiers.map(([label, id]) => (
            <div className="contents" key={label}>
              <dt>{label}</dt>
              <dd>
                <CopyValue label={label} value={id} />
              </dd>
            </div>
          ))}
          <dt>{entry.kind === 'river' ? 'Requested by' : 'Operator'}</dt>
          <dd>{entry.actor || 'Unknown operator'}</dd>
          <dt>{entry.kind === 'river' ? 'Event time' : 'Created'}</dt>
          <dd>{formatDateTime(entry.created_at)}</dd>
          {entry.kind !== 'river' && (
            <>
              <dt>Updated</dt>
              <dd>{formatDateTime(entry.updated_at)}</dd>
            </>
          )}
        </dl>
      </section>
      {entry.kind === 'request' && <JSONBlock title="Submitted filter" value={entry.filter} />}
      {(entry.transformer?.payload || entry.transformer?.headers) && (
        <JSONBlock title="JSONata transformations" value={entry.transformer} />
      )}
    </InspectorDrawer>
  );
}

function JSONBlock({ title, value }: { title: string; value: unknown }) {
  return (
    <section className="drawer-section">
      <h3 className="detail-heading">{title}</h3>
      <pre tabIndex={0} className="code-view">
        <code>{JSON.stringify(value ?? {}, null, 2)}</code>
      </pre>
    </section>
  );
}
