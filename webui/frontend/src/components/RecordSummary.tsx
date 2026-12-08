import { ChartNoAxesColumn, ChevronDown, Copy, ListFilter } from 'lucide-react';
import { useEffect, useState } from 'react';
import { summarizeRecords } from '../api/client';
import { formatDateTime } from '../lib/format';
import type { RecordFilter, RecordSummary as Summary, ServiceCauseCount } from '../types/api';
import { CauseChart } from './CauseChart';

interface RecordSummaryProps {
  filter: RecordFilter;
  requestTimeoutMs: number;
  refreshRevision: number;
  disabled: boolean;
  onSelectGroup: (group: ServiceCauseCount) => void;
  onSelectService: (name: string) => void;
}

export function RecordSummary({
  filter,
  requestTimeoutMs,
  refreshRevision,
  disabled,
  onSelectGroup,
  onSelectService,
}: RecordSummaryProps) {
  const [summary, setSummary] = useState<Summary | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [copyMessage, setCopyMessage] = useState<string | null>(null);
  const [updatedAt, setUpdatedAt] = useState<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    setIsLoading(true);
    setSummary(null);
    setError(null);
    setCopyMessage(null);
    setUpdatedAt(null);
    summarizeRecords(requestTimeoutMs, filter, controller.signal)
      .then((result) => {
        if (controller.signal.aborted) return;
        setSummary(result);
        setUpdatedAt(new Date().toISOString());
      })
      .catch((cause) => {
        if (!controller.signal.aborted)
          setError(cause instanceof Error ? cause.message : 'Unable to load summary.');
      })
      .finally(() => {
        if (!controller.signal.aborted) setIsLoading(false);
      });
    return () => controller.abort();
  }, [filter, refreshRevision, requestTimeoutMs]);

  async function copy() {
    if (!summary) return;
    const quote = (value: string) => JSON.stringify(value);
    const lines = [
      'Service\tCause\tCount',
      ...summary.groups.map(
        (group) => `${quote(group.service_name)}\t${quote(group.cause)}\t${group.count}`,
      ),
      `Total matching records\t\t${summary.total}`,
    ];
    try {
      await navigator.clipboard.writeText(lines.join('\n'));
      setCopyMessage(`Copied ${summary.groups.length} groups.`);
    } catch {
      setCopyMessage('Clipboard unavailable. Select and copy the table text.');
    }
  }

  const counts = new Map<string, number>();
  for (const group of summary?.groups ?? []) {
    counts.set(group.service_name, (counts.get(group.service_name) ?? 0) + group.count);
  }
  const services = [...counts].sort((a, b) => b[1] - a[1]).slice(0, 4);
  const groups = summary?.groups ?? [];
  const chartGroups = groups.slice(0, 40);
  return (
    <section aria-label="Error summary" aria-busy={isLoading} className="overview">
      <div className="metric-band">
        <div className="volume">
          <div className="metric-title">
            <ChartNoAxesColumn size={17} /> Matching messages
          </div>
          <strong className="metric-number" role="status">
            {summary?.total.toLocaleString() ?? '—'}
          </strong>
          <CauseChart groups={chartGroups} disabled={disabled} onSelect={onSelectGroup} />
          <div className="volume-foot">
            <span>
              {summary && summary.group_count > chartGroups.length
                ? `Top ${chartGroups.length} causes`
                : 'Volume by cause'}
            </span>
            <span>
              {summary
                ? summary.group_count.toLocaleString() + ' groups'
                : isLoading
                  ? 'Loading…'
                  : 'Unavailable'}
            </span>
          </div>
        </div>
        <div className="ranking">
          <div className="ranking-head">
            <h3>Top services</h3>
            <span>
              {summary && summary.group_count > groups.length
                ? 'Within displayed causes'
                : 'By message count'}
            </span>
          </div>
          {services.length ? (
            <ol>
              {services.map(([name, count]) => (
                <li key={name}>
                  <button
                    type="button"
                    className="rank-service"
                    aria-label={`Filter by service ${name || '(missing service)'}`}
                    disabled={disabled}
                    onClick={() => onSelectService(name)}
                  >
                    <span className="rank-name" title={name}>
                      {name || 'Unknown'}
                    </span>
                    <span className="rank-track">
                      <i style={{ width: (count / services[0][1]) * 100 + '%' }} />
                    </span>
                    <span className="rank-count">{count.toLocaleString()}</span>
                  </button>
                </li>
              ))}
            </ol>
          ) : (
            <p className="text-muted">
              {isLoading
                ? 'Loading services…'
                : error
                  ? 'Service counts unavailable'
                  : 'No matching services'}
            </p>
          )}
        </div>
      </div>
      <details className="cause-details">
        <summary>
          <ListFilter size={16} />
          <b>Cause breakdown</b>
          <span>{summary?.group_count.toLocaleString() ?? '—'}</span>
          <ChevronDown className="disclosure" size={16} />
        </summary>
        <div className="flex flex-wrap items-center justify-between gap-2 border-y border-line px-4 py-2">
          <span className="text-xs text-muted">Select a cause to filter records</span>
          <button
            type="button"
            disabled={!summary || isLoading}
            onClick={() => void copy()}
            className="btn min-h-8 text-xs"
          >
            <Copy size={13} /> Copy summary
          </button>
        </div>
        {copyMessage && (
          <p role="status" className="border-b border-line px-4 py-2 text-xs text-accent">
            {copyMessage}
          </p>
        )}
        {!summary ? (
          !error && (
            <p role="status" className="px-4 py-6 text-sm text-muted">
              Loading summary…
            </p>
          )
        ) : (
          <>
            <div className="max-h-60 overflow-auto">
              <table className="reference-table w-full min-w-[620px] table-fixed border-collapse text-left text-sm">
                <thead className="sticky top-0 bg-input text-xs font-medium text-muted">
                  <tr className="border-b border-line">
                    <th scope="col" className="w-40 px-4 py-2 font-medium">
                      Service
                    </th>
                    <th scope="col" className="px-4 py-2 font-medium">
                      Cause
                    </th>
                    <th scope="col" className="w-20 px-4 py-2 text-right font-medium">
                      Count
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {summary.groups.map((group) => (
                    <tr
                      key={JSON.stringify([group.service_name, group.cause])}
                      className="border-b border-line/70 last:border-b-0 hover:bg-hover"
                    >
                      <td className="px-4 py-2 align-top">
                        <span className="service-tag" title={group.service_name}>
                          {group.service_name || 'Unknown'}
                        </span>
                      </td>
                      <td className="px-4 py-2">
                        <button
                          type="button"
                          disabled={disabled}
                          onClick={() => onSelectGroup(group)}
                          className="block w-full break-words text-left text-[13px] leading-5 text-muted hover:text-ink focus:text-accent disabled:opacity-40"
                        >
                          {group.cause || '(empty cause)'}
                        </button>
                      </td>
                      <td className="px-4 py-2 text-right align-top font-mono text-xs tabular-nums">
                        {group.count.toLocaleString()}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {summary.groups.length === 0 && (
                <p className="px-4 py-6 text-sm text-muted">No records match this search.</p>
              )}
            </div>
            {summary.group_count > summary.groups.length && (
              <p className="border-t border-line px-4 py-2 text-xs text-warning">
                Showing the {summary.groups.length.toLocaleString()} largest groups of{' '}
                {summary.group_count.toLocaleString()}. Narrow the search to see the remaining
                groups.
              </p>
            )}
            <div className="flex flex-wrap justify-between gap-2 border-t border-line px-4 py-2 text-xs text-faint">
              {updatedAt && <span>Updated {formatDateTime(updatedAt)}</span>}
            </div>
          </>
        )}
      </details>
      {error && (
        <p role="alert" className="px-4 py-3 text-danger">
          {error} Use Refresh to try again.
        </p>
      )}
    </section>
  );
}
