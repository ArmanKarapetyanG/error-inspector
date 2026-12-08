import { ArrowUpRight, ChevronRight, Fingerprint, RefreshCw, UserRound } from 'lucide-react';
import { useEffect, useState } from 'react';
import { listHistory } from '../api/client';
import { FilterHeading, FilterOptions, TimeWindow } from '../components/FilterControls';
import {
  HistoryActionIcon,
  HistoryDetails,
  historyActionLabel,
  HistoryOutcome,
} from '../components/HistoryDetails';
import { compactID, filterDateRange, formatDate, formatTime } from '../lib/format';
import { useAutoFilterDraft } from '../hooks/useAutoFilterDraft';
import type {
  HistoryAction,
  HistoryEntry,
  HistoryFilter,
  HistoryView,
  SessionSettings,
} from '../types/api';

interface HistoryPageProps {
  settings: SessionSettings;
  onInspectRecord: (recordID: string) => void;
}

interface FilterDraft {
  actor: string;
  action: HistoryAction | '';
  recordID: string;
  createdFrom: string;
  createdTo: string;
}

interface PageCursor {
  before: string;
  previous: string[];
  number: number;
}

const emptyDraft: FilterDraft = {
  actor: '',
  action: '',
  recordID: '',
  createdFrom: '',
  createdTo: '',
};
const firstPage = (): PageCursor => ({ before: '', previous: [], number: 1 });
const tabs = [
  { kind: 'activity', label: 'Activity' },
  { kind: 'action', label: 'DLQ actions' },
  { kind: 'request', label: 'Async requests' },
] as const;
const firstPages = (): Record<HistoryView, PageCursor> => ({
  activity: firstPage(),
  action: firstPage(),
  request: firstPage(),
});

export function HistoryPage({ settings, onInspectRecord }: HistoryPageProps) {
  const [kind, setKind] = useState<HistoryView>('activity');
  const [draft, setDraft] = useAutoFilterDraft(emptyDraft, apply);
  const [filter, setFilter] = useState<HistoryFilter>({});
  const [pages, setPages] = useState(firstPages);
  const [revision, setRevision] = useState(0);
  const [items, setItems] = useState<HistoryEntry[]>([]);
  const [nextCursor, setNextCursor] = useState('');
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [filterError, setFilterError] = useState<string | null>(null);
  const [selected, setSelected] = useState<HistoryEntry | null>(null);
  const page = pages[kind];
  const [advanced, setAdvanced] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    setIsLoading(true);
    setError(null);
    setItems([]);
    setNextCursor('');
    setSelected(null);
    listHistory(
      settings.request_timeout_ms,
      { ...filter, kind, before: page.before, limit: settings.history_page_limit },
      controller.signal,
    )
      .then((response) => {
        if (controller.signal.aborted) return;
        setItems(response.items);
        setNextCursor(response.next_cursor);
      })
      .catch((cause: unknown) => {
        if (!controller.signal.aborted) {
          setError(cause instanceof Error ? cause.message : 'Unable to load history.');
        }
      })
      .finally(() => {
        if (!controller.signal.aborted) setIsLoading(false);
      });
    return () => controller.abort();
  }, [
    kind,
    filter,
    page.before,
    revision,
    settings.history_page_limit,
    settings.request_timeout_ms,
  ]);

  function updateDraft<K extends keyof FilterDraft>(key: K, value: FilterDraft[K]) {
    setDraft({ ...draft, [key]: value }, key === 'action' ? 'immediate' : 'debounced');
    setFilterError(null);
  }

  function apply(draft: FilterDraft) {
    const dates = filterDateRange(draft.createdFrom, draft.createdTo);
    if (typeof dates === 'string') {
      setAdvanced(true);
      setFilterError(dates);
      return;
    }
    setIsLoading(true);
    setFilter({
      ...(draft.actor.trim() ? { actor: draft.actor.trim() } : {}),
      ...(draft.action ? { action: draft.action } : {}),
      ...(draft.recordID.trim() ? { record_id: draft.recordID.trim() } : {}),
      ...dates,
    });
    setPages(firstPages());
  }

  function changePage(direction: 'previous' | 'next') {
    if (isLoading) return;
    if (direction === 'next' && !nextCursor) return;
    if (direction === 'previous' && page.previous.length === 0) return;
    setIsLoading(true);
    setPages((current) => ({
      ...current,
      [kind]:
        direction === 'next'
          ? {
              before: nextCursor,
              previous: [...page.previous, page.before].slice(-settings.max_previous_history_pages),
              number: page.number + 1,
            }
          : {
              before: page.previous[page.previous.length - 1],
              previous: page.previous.slice(0, -1),
              number: page.number - 1,
            },
    }));
  }

  function refresh() {
    setIsLoading(true);
    setPages((current) => ({ ...current, [kind]: firstPage() }));
    setRevision((value) => value + 1);
  }

  return (
    <section aria-label="History" className="min-w-0 space-y-4">
      <div className="page-heading">
        <div>
          <h1>Recovery history</h1>
          <p>Operator actions, async requests and River job events.</p>
        </div>
        <button
          type="button"
          disabled={isLoading}
          onClick={refresh}
          className="btn"
          aria-label="Refresh history from newest entries"
        >
          <RefreshCw size={14} aria-hidden="true" className={isLoading ? 'animate-spin' : ''} />
          Refresh
        </button>
      </div>

      <div className="work-panel min-w-0 border border-line bg-panel">
        <div
          role="tablist"
          aria-label="History type"
          className="flex border-b border-line bg-input"
        >
          {tabs.map(({ kind: tab, label }) => (
            <button
              key={tab}
              id={`history-tab-${tab}`}
              role="tab"
              type="button"
              aria-selected={kind === tab}
              aria-controls="history-results"
              className={`border-r border-line px-4 py-3 text-sm focus:bg-hover focus:outline-none ${kind === tab ? 'bg-panel font-semibold text-accent' : 'text-muted hover:bg-hover hover:text-ink'}`}
              onClick={() => {
                if (tab !== kind) {
                  setIsLoading(true);
                  setKind(tab);
                }
              }}
            >
              {label}
            </button>
          ))}
        </div>
        <section aria-label="History filters" className="record-query history-query">
          <FilterHeading
            label="Action"
            options={
              [
                ['', 'All actions'],
                ['resend', historyActionLabel('resend')],
                ['process_ok', historyActionLabel('process_ok')],
                ['revert', historyActionLabel('revert')],
              ] as const
            }
            value={draft.action}
            onChange={(value) => updateDraft('action', value)}
          />
          <div className="query-fields">
            <label className="query-field">
              <span>
                <UserRound size={13} aria-hidden="true" /> Operator
              </span>
              <input
                className="field"
                type="search"
                placeholder="Username or email"
                value={draft.actor}
                onChange={(event) => updateDraft('actor', event.target.value)}
              />
            </label>
            <label className="query-field">
              <span>
                <Fingerprint size={13} aria-hidden="true" /> Record ID
              </span>
              <input
                className="field font-mono"
                placeholder="Exact record ID"
                value={draft.recordID}
                onChange={(event) => updateDraft('recordID', event.target.value)}
              />
            </label>
          </div>
          <FilterOptions
            panelID="history-advanced-filters"
            expanded={advanced}
            count={[draft.createdFrom, draft.createdTo].filter(Boolean).length}
            onToggle={() => setAdvanced((open) => !open)}
            onReset={() => {
              setAdvanced(false);
              setFilterError(null);
              setDraft(emptyDraft, 'immediate');
            }}
          />
          {advanced && (
            <div id="history-advanced-filters" className="advanced-fields">
              <TimeWindow
                from={draft.createdFrom}
                until={draft.createdTo}
                onFromChange={(value) => updateDraft('createdFrom', value)}
                onUntilChange={(value) => updateDraft('createdTo', value)}
              />
            </div>
          )}
          {filterError && (
            <p
              role="alert"
              className="border-l-2 border-danger bg-danger/5 px-3 py-2 text-sm text-danger"
            >
              {filterError}
            </p>
          )}
        </section>

        <div className="ledger-tools">
          <div className="ledger-count">
            <h2>
              {{ activity: 'Activity log', action: 'Action log', request: 'Request log' }[kind]}
            </h2>
            <p role="status" aria-live="polite" className="text-xs text-muted">
              {isLoading ? 'Loading history…' : `${items.length} entries on this page`}
            </p>
          </div>
          <nav aria-label="History pages" className="flex items-center gap-2">
            <span className="mr-2 text-xs tabular-nums text-muted">Page {page.number}</span>
            <button
              type="button"
              className="btn min-h-8 px-2.5 text-xs"
              disabled={isLoading || page.previous.length === 0}
              onClick={() => changePage('previous')}
            >
              Prev
            </button>
            <button
              type="button"
              className="btn min-h-8 px-2.5 text-xs"
              disabled={isLoading || !nextCursor}
              onClick={() => changePage('next')}
            >
              Next
            </button>
          </nav>
        </div>

        <div
          id="history-results"
          role="tabpanel"
          aria-labelledby={`history-tab-${kind}`}
          aria-busy={isLoading}
        >
          {error && (
            <div
              role="alert"
              className="flex items-center justify-between gap-3 border-b border-line border-l-2 border-l-danger bg-danger/5 p-4"
            >
              <p className="text-sm text-danger">{error}</p>
              <button
                type="button"
                className="btn"
                onClick={() => setRevision((value) => value + 1)}
              >
                Retry
              </button>
            </div>
          )}
          <div className="ledger-wrap">
            <table className="ledger history-grid">
              <caption className="sr-only">Recovery history, newest entries first</caption>
              <colgroup>
                <col className="col-action" />
                <col />
                <col className="col-outcome" />
                <col className="col-time" />
                <col className="col-open" />
              </colgroup>
              <thead>
                <tr>
                  <th scope="col">Action / operator</th>
                  <th scope="col">{kind === 'request' ? 'Request' : 'Service / record'}</th>
                  <th scope="col">
                    {{ activity: 'Event / outcome', action: 'Outcome', request: 'Progress' }[kind]}
                  </th>
                  <th scope="col">Time / UTC</th>
                  <th scope="col">
                    <span className="sr-only">Details</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {items.map((item) => (
                  <tr
                    key={item.id}
                    data-selected={selected?.id === item.id || undefined}
                    onClick={(event) => {
                      if (!window.getSelection()?.toString()) {
                        event.currentTarget
                          .querySelector<HTMLButtonElement>('button[data-open]')
                          ?.focus({ preventScroll: true });
                        setSelected(item);
                      }
                    }}
                  >
                    <td className="history-action">
                      <div className="action-with-icon">
                        <HistoryActionIcon entry={item} />
                        <div>
                          <strong>
                            {item.kind === 'river' && 'River · '}
                            {historyActionLabel(item.action)}
                          </strong>
                          <small title={item.actor}>
                            {item.kind === 'river' && 'Requested by '}
                            {item.actor || 'Unknown operator'}
                          </small>
                        </div>
                      </div>
                    </td>
                    <td className="history-request">
                      <span
                        className="entry-title"
                        title={item.service_name || item.topic || undefined}
                      >
                        {item.service_name ||
                          item.topic ||
                          (item.record_id ? 'Single record' : 'All matching records')}
                      </span>
                      <div className="entry-ref">
                        {item.record_id ? (
                          <button
                            type="button"
                            title={item.record_id}
                            aria-label={`Inspect record ${item.record_id}`}
                            onClick={(event) => {
                              event.stopPropagation();
                              onInspectRecord(item.record_id);
                            }}
                          >
                            {compactID(item.record_id)}
                            <ArrowUpRight size={12} />
                          </button>
                        ) : (
                          <span title={item.job_id || item.task_id}>
                            {item.job_id ? 'Job' : 'Task'} {compactID(item.job_id || item.task_id)}
                          </span>
                        )}
                        {(item.cause || item.topic) && (
                          <span className="entry-description" title={item.cause || item.topic}>
                            {item.cause || item.topic}
                          </span>
                        )}
                      </div>
                    </td>
                    <td className="history-outcome">
                      <HistoryOutcome entry={item} />
                      {item.kind === 'river' && item.river.attempt != null && (
                        <small>Attempt {item.river.attempt}</small>
                      )}
                      {item.kind === 'action' && (
                        <small>
                          {item.from_status || '—'} → {item.to_status || '—'}
                        </small>
                      )}
                      {item.kind === 'request' && item.job_id && (
                        <small>
                          {(item.processed_count ?? 0).toLocaleString()} completed ·{' '}
                          {(item.failed_count ?? 0).toLocaleString()} failed
                        </small>
                      )}
                    </td>
                    <td className="history-time">
                      <time dateTime={item.created_at}>
                        {formatTime(item.created_at).replace(' UTC', '')}
                        <span className="mobile-zone"> UTC</span>
                        <small>{formatDate(item.created_at)}</small>
                      </time>
                    </td>
                    <td className="history-detail">
                      <button
                        type="button"
                        data-open
                        className="open-entry"
                        title="View details"
                        aria-label={
                          item.kind === 'river'
                            ? `Details for River job #${item.river.job_id}`
                            : `Details for ${historyActionLabel(item.action)} by ${item.actor || 'unknown operator'}`
                        }
                        onClick={(event) => {
                          event.stopPropagation();
                          setSelected(item);
                        }}
                      >
                        <ChevronRight size={16} />
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {!isLoading && !error && items.length === 0 && (
            <div className="py-12 text-center">
              <p className="text-sm font-medium">No history matches this search.</p>
            </div>
          )}
        </div>
      </div>
      {selected && (
        <HistoryDetails
          entry={selected}
          onClose={() => setSelected(null)}
          onInspectRecord={onInspectRecord}
        />
      )}
    </section>
  );
}
