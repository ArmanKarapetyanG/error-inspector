import { Braces, Fingerprint, Layers2, Search, ListFilter, X } from 'lucide-react';
import { useState } from 'react';
import { useAutoFilterDraft } from '../hooks/useAutoFilterDraft';
import { filterDateRange } from '../lib/format';
import type { RecordFilter, Status } from '../types/api';
import { FilterHeading, FilterOptions, TimeWindow } from './FilterControls';

interface RecordFiltersProps {
  filter: RecordFilter;
  limit: number;
  defaultLimit: number;
  maxLimit: number;
  disabled: boolean;
  services: string[];
  servicesError: string | null;
  onApply: (filter: RecordFilter, limit: number) => void;
  onEdit: () => void;
}

interface FilterDraft {
  status: Status | '';
  service: string;
  topic: string;
  recordID: string;
  operationID: string;
  causeContains: string;
  causeExact?: string;
  dataContains: string;
  createdFrom: string;
  createdTo: string;
  limit: string;
}

export function RecordFilters({
  filter,
  limit,
  defaultLimit,
  maxLimit,
  disabled,
  services,
  servicesError,
  onApply,
  onEdit,
}: RecordFiltersProps) {
  const [draft, setDraft] = useAutoFilterDraft(() => toDraft(filter, limit), apply, disabled);
  const [advanced, setAdvanced] = useState(
    Boolean(
      filter.record_id ||
      filter.operation_id ||
      filter.data_contains ||
      filter.created_from ||
      filter.created_to ||
      limit !== defaultLimit,
    ),
  );
  const [error, setError] = useState<string | null>(null);
  const advancedCount = [
    draft.recordID,
    draft.operationID,
    draft.dataContains,
    draft.createdFrom,
    draft.createdTo,
    Number(draft.limit) !== defaultLimit,
  ].filter(Boolean).length;
  const selectedService = draft.service.startsWith('service:') ? draft.service.slice(8) : undefined;

  function update<K extends keyof FilterDraft>(key: K, value: FilterDraft[K]) {
    onEdit();
    setError(null);
    const discrete = key === 'status' || key === 'service' || key === 'causeExact';
    setDraft({ ...draft, [key]: value }, discrete ? 'immediate' : 'debounced');
  }

  function apply(draft: FilterDraft) {
    const pageSize = Number(draft.limit);
    if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > maxLimit) {
      setAdvanced(true);
      setError(`Rows per page must be between 1 and ${maxLimit}.`);
      return;
    }
    const dates = filterDateRange(draft.createdFrom, draft.createdTo);
    if (typeof dates === 'string') {
      setError(dates);
      return;
    }
    onApply({ ...fromDraft(draft), ...dates }, pageSize);
  }

  return (
    <section aria-label="Record filters" className="record-query">
      <fieldset disabled={disabled}>
        <legend className="sr-only">Record filters</legend>
        <FilterHeading
          label="Status"
          options={
            [
              ['', 'All'],
              ['pending', 'Pending'],
              ['processed', 'Processed'],
              ['resent', 'Resent'],
            ] as const
          }
          value={draft.status}
          onChange={(value) => update('status', value)}
        />
        <div className="query-fields">
          <label className="query-field">
            <span>
              <Search size={13} aria-hidden="true" />
              Error text
            </span>
            <input
              value={draft.causeContains}
              onChange={(event) => update('causeContains', event.target.value)}
              placeholder="Search error text"
              className="field"
            />
          </label>
          <label className="query-field">
            <span>
              <Layers2 size={13} aria-hidden="true" />
              Service
            </span>
            <select
              value={draft.service}
              onChange={(event) => update('service', event.target.value)}
              className="field"
            >
              <option value="all">All services</option>
              {services.includes('') && <option value="service:">Missing service</option>}
              {selectedService !== undefined && !services.includes(selectedService) && (
                <option value={draft.service}>{selectedService || 'Missing service'}</option>
              )}
              {services.filter(Boolean).map((service) => (
                <option key={service} value={`service:${service}`}>
                  {service}
                </option>
              ))}
            </select>
          </label>
          <label className="query-field">
            <span>
              <Braces size={13} aria-hidden="true" />
              Topic
            </span>
            <input
              value={draft.topic}
              onChange={(event) => update('topic', event.target.value)}
              placeholder="Exact topic name"
              className="field font-mono"
            />
          </label>
        </div>
        {draft.causeExact !== undefined && (
          <div className="exact-cause">
            <ListFilter size={15} aria-hidden="true" />
            <div>
              <strong>Exact cause</strong>
              <p>{draft.causeExact || '(empty cause)'}</p>
            </div>
            <button
              type="button"
              aria-label="Remove exact cause"
              title="Remove exact cause"
              onClick={() => update('causeExact', undefined)}
            >
              <X size={15} />
            </button>
          </div>
        )}
        <FilterOptions
          panelID="advanced-filters"
          expanded={advanced}
          count={advancedCount}
          onToggle={() => setAdvanced((value) => !value)}
          onReset={() => {
            setAdvanced(false);
            setError(null);
            setDraft(toDraft({ status: 'pending' }, defaultLimit), 'immediate');
          }}
        />
        {advanced && (
          <div id="advanced-filters" className="advanced-fields">
            <TimeWindow
              from={draft.createdFrom}
              until={draft.createdTo}
              onFromChange={(value) => update('createdFrom', value)}
              onUntilChange={(value) => update('createdTo', value)}
            />
            <section className="query-match">
              <header>
                <h3>
                  <Fingerprint size={15} />
                  Message details
                </h3>
              </header>
              <div className="query-pair">
                <label className="field-label">
                  <span>Record ID</span>
                  <input
                    value={draft.recordID}
                    onChange={(event) => update('recordID', event.target.value)}
                    placeholder="Record ID"
                    className="field font-mono"
                  />
                </label>
                <label className="field-label">
                  <span>Operation ID</span>
                  <input
                    value={draft.operationID}
                    onChange={(event) => update('operationID', event.target.value)}
                    placeholder="Kafka message key"
                    className="field font-mono"
                  />
                </label>
              </div>
            </section>
            <div className="query-page-size">
              <label className="field-label">
                <span>Rows per page</span>
                <input
                  type="number"
                  min="1"
                  max={maxLimit}
                  required
                  value={draft.limit}
                  onChange={(event) => update('limit', event.target.value)}
                  className="field tabular-nums"
                />
              </label>
            </div>
            <div className="query-json">
              <label className="field-label">
                <span>Payload contains</span>
                <input
                  value={draft.dataContains}
                  onChange={(event) => update('dataContains', event.target.value)}
                  placeholder="Search all matching payloads"
                  className="field font-mono"
                />
              </label>
            </div>
          </div>
        )}
        {servicesError && (
          <p role="alert" className="text-xs text-warning">
            {servicesError}
          </p>
        )}
        {error && (
          <p
            role="alert"
            className="border-l-2 border-danger bg-danger/5 px-3 py-2 text-sm text-danger"
          >
            {error}
          </p>
        )}
      </fieldset>
    </section>
  );
}

function toDraft(filter: RecordFilter, limit: number): FilterDraft {
  return {
    status: filter.status ?? '',
    service: filter.service_name === undefined ? 'all' : `service:${filter.service_name}`,
    topic: filter.topic ?? '',
    recordID: filter.record_id ?? '',
    operationID: filter.operation_id ?? '',
    causeContains: filter.cause_contains ?? '',
    causeExact: filter.cause_exact,
    dataContains: filter.data_contains ?? '',
    createdFrom: localDateTime(filter.created_from),
    createdTo: localDateTime(filter.created_to),
    limit: String(limit),
  };
}

function fromDraft(draft: FilterDraft): RecordFilter {
  const filter: RecordFilter = {};
  if (draft.status) filter.status = draft.status;
  if (draft.service.startsWith('service:')) filter.service_name = draft.service.slice(8);
  if (draft.topic) filter.topic = draft.topic;
  if (draft.recordID) filter.record_id = draft.recordID;
  if (draft.operationID) filter.operation_id = draft.operationID;
  if (draft.causeContains) filter.cause_contains = draft.causeContains;
  if (draft.causeExact !== undefined) filter.cause_exact = draft.causeExact;
  if (draft.dataContains) filter.data_contains = draft.dataContains;
  return filter;
}

function localDateTime(value?: string): string {
  if (!value) return '';
  const date = new Date(value);
  const pad = (part: number) => String(part).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}
