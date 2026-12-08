import { Braces, List, ScanLine } from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { ApiError, markProcessed, resendRecord, revertProcessed } from '../api/client';
import { formatDateTime } from '../lib/format';
import type {
  ErrorRecord,
  RecordHeader,
  StatusResponse,
  TaskType,
  Transformer,
} from '../types/api';
import { CopyValue, InspectorDrawer } from './InspectorDrawer';
import { StatusBadge } from './StatusBadge';
import { TransformerPanel } from './TransformerPanel';

interface ActionPanelProps {
  record: ErrorRecord;
  canWrite: boolean;
  requestTimeoutMs: number;
  onClose: () => void;
  onUpdated: (result: StatusResponse) => void;
  onAccepted: (taskID: string, recordID: string, type?: TaskType) => void;
  hasActiveTask: boolean;
  disabled?: boolean;
  onBusyChange?: (busy: boolean) => void;
}

type Action = 'resend' | 'process' | 'revert';

const progressMessages = {
  resend: 'Queueing resend…',
  process: 'Queueing Mark OK…',
  revert: 'Returning record to pending…',
};

export function ActionPanel({
  record,
  canWrite,
  requestTimeoutMs,
  onClose,
  onUpdated,
  onAccepted,
  hasActiveTask,
  disabled = false,
  onBusyChange,
}: ActionPanelProps) {
  const [view, setView] = useState<'payload' | 'headers'>('payload');
  const mountedRef = useRef(false);
  const requestInFlightRef = useRef(false);
  const busyCallbackRef = useRef(onBusyChange);
  const [action, setAction] = useState<Action | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [transformer, setTransformer] = useState<Transformer>({});
  const payload = useMemo(() => JSON.stringify(record.payload, null, 2), [record.payload]);
  const isBusy = action !== null;

  useEffect(() => {
    busyCallbackRef.current = onBusyChange;
  }, [onBusyChange]);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      if (requestInFlightRef.current) {
        busyCallbackRef.current?.(false);
      }
    };
  }, []);

  async function runAction(nextAction: Action) {
    if (!canWrite || requestInFlightRef.current || hasActiveTask || disabled) {
      return;
    }

    requestInFlightRef.current = true;
    setAction(nextAction);
    setError(null);
    onBusyChange?.(true);

    try {
      if (nextAction === 'revert') {
        const result = await revertProcessed(requestTimeoutMs, record.id);
        if (mountedRef.current) onUpdated(result);
      } else {
        const result = await (nextAction === 'resend'
          ? resendRecord(requestTimeoutMs, record.id, transformer)
          : markProcessed(requestTimeoutMs, record.id));
        onAccepted(result.task_id, record.id, nextAction === 'resend' ? 'resend' : 'process_ok');
      }
    } catch (cause) {
      if (mountedRef.current) {
        if (cause instanceof ApiError && cause.status === 409 && cause.taskID) {
          onAccepted(cause.taskID, record.id);
        }
        setError(
          cause instanceof Error
            ? cause.message
            : 'The action could not be completed. Refresh the record before retrying.',
        );
      }
    } finally {
      requestInFlightRef.current = false;
      if (mountedRef.current) {
        setAction(null);
        onBusyChange?.(false);
      }
    }
  }

  return (
    <InspectorDrawer
      title="Record inspector"
      context="Messages / Record"
      icon={ScanLine}
      status={<StatusBadge status={record.status} />}
      closeLabel="Close record details"
      busy={isBusy}
      onClose={onClose}
      footer={
        <div className="space-y-2">
          <div className="grid grid-cols-3 gap-2">
            <button
              type="button"
              disabled={!canWrite || isBusy || hasActiveTask || disabled}
              onClick={() => void runAction('resend')}
              className="btn btn-primary"
            >
              Resend
            </button>
            <button
              type="button"
              disabled={
                !canWrite || isBusy || hasActiveTask || disabled || record.status === 'processed'
              }
              onClick={() => void runAction('process')}
              className="btn"
            >
              Mark OK
            </button>
            <button
              type="button"
              disabled={
                !canWrite || isBusy || hasActiveTask || disabled || record.status === 'pending'
              }
              onClick={() => void runAction('revert')}
              className="btn"
            >
              Revert
            </button>
          </div>
          <p role="status" aria-live="polite" className="text-xs leading-5 text-muted">
            {!canWrite
              ? 'Read-only access. Recovery actions require write access.'
              : action
                ? progressMessages[action]
                : hasActiveTask
                  ? 'An action is queued or running. You can close this panel and continue inspecting records.'
                  : 'Resend and Mark OK run in the background. Status changes after completion.'}
          </p>
          {error && (
            <div
              role="alert"
              className="rounded-none border border-line border-l-4 bg-danger/5 p-2"
            >
              <p className="mb-1 text-xs font-bold uppercase">Action failed</p>
              <p className="break-words text-sm">{error}</p>
            </div>
          )}
        </div>
      }
    >
      <section className="drawer-section">
        <div className="error-excerpt">
          <h3>Error details</h3>
          <p tabIndex={0}>{record.error_details || 'No error details provided.'}</p>
        </div>
        <dl className="detail-fields">
          <dt>Service</dt>
          <dd>{record.service_name || '(unknown)'}</dd>
          <dt>Topic</dt>
          <dd>{record.topic || '(unknown)'}</dd>
          <dt>Record ID</dt>
          <dd>
            <CopyValue label="Record ID" value={record.id} />
          </dd>
          <dt>Operation</dt>
          <dd>
            {record.operation_id ? (
              <CopyValue label="Operation ID" value={record.operation_id} />
            ) : (
              '—'
            )}
          </dd>
          <dt>DLQ</dt>
          <dd>{record.dlq_topic || '—'}</dd>
          <dt>Kafka position</dt>
          <dd>
            {record.partition}:{record.offset}
          </dd>
          <dt>Created</dt>
          <dd>
            <time dateTime={record.created_at}>{formatDateTime(record.created_at)}</time>
          </dd>
        </dl>
      </section>
      <div className="record-content-switch" role="group" aria-label="Message content">
        <button type="button" aria-pressed={view === 'payload'} onClick={() => setView('payload')}>
          <Braces size={14} />
          Payload
        </button>
        <button type="button" aria-pressed={view === 'headers'} onClick={() => setView('headers')}>
          <List size={14} />
          Headers{record.headers && <span>{record.headers.length}</span>}
        </button>
      </div>
      {view === 'payload' ? (
        <section aria-label="Record payload" className="drawer-section">
          <div className="code-caption">
            {record.payload_encoding === 'base64' ? 'Base64 · raw bytes' : 'JSON'}
          </div>
          <pre tabIndex={0} aria-label="Message payload" className="code-view">
            <code>{payload}</code>
          </pre>
        </section>
      ) : (
        <section aria-label="Record headers" className="drawer-section">
          {record.headers === undefined ? (
            <p className="text-xs text-muted">Headers are unavailable from this server version.</p>
          ) : record.headers.length === 0 ? (
            <p className="text-xs text-muted">No headers</p>
          ) : (
            <div className="max-h-96 overflow-auto border border-line">
              <table className="reference-table w-full table-fixed text-left text-xs">
                <thead className="border-b border-line bg-canvas text-muted">
                  <tr>
                    <th scope="col" className="w-1/3 border-r border-line p-2 font-medium">
                      Name
                    </th>
                    <th scope="col" className="p-2 font-medium">
                      Value
                    </th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-line font-mono">
                  {record.headers.map((header, index) => (
                    <tr key={`${record.id}:${index}`} className="align-top">
                      <th scope="row" className="border-r border-line p-2 font-normal">
                        <code className="whitespace-pre-wrap break-all">
                          {formatHeaderText(header.key, header.key_encoding)}
                        </code>
                        {header.key_encoding === 'base64' && (
                          <span className="mt-1 block font-sans text-[10px] text-muted">
                            Base64
                          </span>
                        )}
                      </th>
                      <td className="p-2">
                        {header.value_encoding === 'base64' && (
                          <span className="mb-1 block font-sans text-[10px] text-muted">
                            Base64
                          </span>
                        )}
                        <pre
                          tabIndex={0}
                          aria-label={`Header ${index + 1} value`}
                          className="max-h-64 overflow-auto whitespace-pre-wrap break-all leading-5 focus:bg-input focus:outline-none"
                        >
                          <code>{formatHeaderText(header.value, header.value_encoding)}</code>
                        </pre>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}

      <TransformerPanel
        value={transformer}
        onChange={(value) => {
          setTransformer(value);
          setError(null);
        }}
        disabled={!canWrite || isBusy || hasActiveTask || disabled}
        scope="record"
      />
    </InspectorDrawer>
  );
}

function formatHeaderText(value: string | null, encoding: RecordHeader['value_encoding']): string {
  if (value === null) return 'null';
  if (value === '') return '""';
  if (encoding === 'base64') return value;

  return /[\u0000-\u001f]/.test(value) ? JSON.stringify(value) : value;
}
