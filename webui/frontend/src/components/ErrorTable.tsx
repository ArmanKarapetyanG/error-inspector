import { ArrowDown, ArrowUp, ArrowUpDown, ChevronRight, Layers2 } from 'lucide-react';
import { formatDate, formatDateTime, formatTime } from '../lib/format';
import type { ErrorRecord, RecordSort, RecordSortField } from '../types/api';
import { StatusBadge } from './StatusBadge';

interface ErrorTableProps {
  records: ErrorRecord[];
  selectedId: string | null;
  sort: RecordSort;
  onSort: (field: RecordSortField) => void;
  onSelectRecord: (record: ErrorRecord) => void;
  disabled?: boolean;
}

export function ErrorTable({
  records,
  selectedId,
  sort,
  onSort,
  onSelectRecord,
  disabled = false,
}: ErrorTableProps) {
  function sortButton(field: RecordSortField, label: string) {
    const isActive = sort.sort_by === field;
    const Icon = isActive ? (sort.sort_order === 'asc' ? ArrowUp : ArrowDown) : ArrowUpDown;
    const ascending = isActive ? sort.sort_order === 'desc' : field === 'service_name';
    const nextOrder = ascending ? 'ascending' : 'descending';

    return (
      <button
        type="button"
        disabled={disabled}
        onClick={() => onSort(field)}
        aria-label={`Sort by ${field === 'created_at' ? 'time' : 'service'}, ${nextOrder}`}
        title={`Sort ${nextOrder}`}
        className={`-mx-1 inline-flex items-center gap-1.5 border border-transparent px-1 py-0.5 text-left hover:bg-hover hover:text-ink focus:border-accent focus:bg-hover focus:outline-none disabled:cursor-default disabled:opacity-40 ${isActive ? 'text-accent' : ''}`}
      >
        {label}
        <Icon size={12} aria-hidden="true" />
      </button>
    );
  }

  return (
    <div className="ledger-wrap">
      <table className="ledger record-grid">
        <caption className="sr-only">
          Error records. Select a service to inspect its payload and available actions. Times are
          shown in UTC.
        </caption>
        <colgroup>
          <col className="col-time" />
          <col className="col-service" />
          <col className="col-position" />
          <col />
          <col className="col-status" />
        </colgroup>
        <thead className="bg-input text-xs text-muted">
          <tr className="border-b border-line">
            <th
              scope="col"
              aria-sort={
                sort.sort_by === 'created_at'
                  ? sort.sort_order === 'asc'
                    ? 'ascending'
                    : 'descending'
                  : undefined
              }
              className="px-4 py-2 font-medium"
            >
              {sortButton('created_at', 'Time / UTC')}
            </th>
            <th
              scope="col"
              aria-sort={
                sort.sort_by === 'service_name'
                  ? sort.sort_order === 'asc'
                    ? 'ascending'
                    : 'descending'
                  : undefined
              }
              className="px-4 py-2 font-medium"
            >
              {sortButton('service_name', 'Service')}
              <span className="topic-heading"> / topic</span>
            </th>
            <th scope="col" className="px-4 py-2 font-medium">
              Position
            </th>
            <th scope="col" className="px-4 py-2 font-medium">
              Cause
            </th>
            <th scope="col" className="px-4 py-2 font-medium">
              Status
            </th>
          </tr>
        </thead>
        <tbody>
          {records.map((record) => {
            const isSelected = record.id === selectedId;
            return (
              <tr
                key={record.id}
                data-selected={isSelected || undefined}
                onClick={
                  disabled
                    ? undefined
                    : () => {
                        if (!window.getSelection()?.toString()) onSelectRecord(record);
                      }
                }
                className={`border-b border-line/70 align-top last:border-b-0 ${disabled ? 'cursor-default' : 'cursor-pointer'} ${isSelected ? 'bg-selected' : 'hover:bg-hover'}`}
              >
                <td className="cell-time px-4 py-2.5 font-mono text-xs tabular-nums">
                  <time dateTime={record.created_at} title={formatDateTime(record.created_at)}>
                    <span className="block whitespace-nowrap">
                      {formatTime(record.created_at).replace(' UTC', '')}
                      <span className="mobile-zone"> UTC</span>
                    </span>
                    <span className="mt-0.5 block whitespace-nowrap text-faint">
                      {formatDate(record.created_at)}
                    </span>
                  </time>
                </td>
                <td className="cell-topic px-4 py-2.5">
                  <div className="action-with-icon">
                    <span className="topic-icon">
                      <Layers2 size={15} />
                    </span>
                    <div>
                      <button
                        type="button"
                        disabled={disabled}
                        aria-pressed={isSelected}
                        aria-label={`Inspect ${record.topic}, partition ${record.partition}, offset ${record.offset}`}
                        title={record.service_name || record.topic}
                        className="entry-title"
                        onClick={(event) => {
                          event.stopPropagation();
                          onSelectRecord(record);
                        }}
                      >
                        {record.service_name || '(unknown service)'}
                      </button>
                      <small title={record.topic}>{record.topic || '(unknown topic)'}</small>
                    </div>
                  </div>
                </td>
                <td
                  className="cell-offset px-4 py-2.5 font-mono text-xs tabular-nums text-muted"
                  title={`${record.partition}:${record.offset}`}
                >
                  <span className="block truncate">
                    <span className="offset-label">Partition:Offset </span>
                    {record.partition}:{record.offset}
                  </span>
                </td>
                <td className="cell-cause px-4 py-2.5 text-muted">
                  <span
                    className="block truncate"
                    title={record.error_details || 'No error details supplied'}
                  >
                    {record.error_details || '—'}
                  </span>
                </td>
                <td className="cell-status px-4 py-2.5">
                  <span className="record-end">
                    <StatusBadge status={record.status} />
                    <ChevronRight size={14} aria-hidden="true" />
                  </span>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
