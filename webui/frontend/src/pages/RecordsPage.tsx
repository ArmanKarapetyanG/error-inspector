import { Check, Inbox, RefreshCw, Send } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { createBulkJob, listRecords, listServices } from '../api/client';
import { ActionPanel } from '../components/ActionPanel';
import { AsyncTasks } from '../components/AsyncTasks';
import { BulkJobs } from '../components/BulkJobs';
import { ErrorTable } from '../components/ErrorTable';
import { RecordFilters } from '../components/RecordFilters';
import { RecordSummary } from '../components/RecordSummary';
import { TransformerPanel } from '../components/TransformerPanel';
import { isTaskActive, useAsyncTasks } from '../hooks/useAsyncTasks';
import { useBulkJobs } from '../hooks/useBulkJobs';
import { formatDateTime } from '../lib/format';
import type {
  AsyncTask,
  BulkJob,
  ErrorRecord,
  RecordFilter,
  RecordSort,
  RecordSortField,
  ServiceCauseCount,
  SessionSettings,
  Status,
  StatusResponse,
  TaskType,
  Transformer,
} from '../types/api';

interface RecordsPageProps {
  visible: boolean;
  canWrite: boolean;
  settings: SessionSettings;
  initialRecordID?: string;
  onBusyChange: (busy: boolean) => void;
}

export function RecordsPage({
  visible,
  canWrite,
  settings,
  initialRecordID,
  onBusyChange,
}: RecordsPageProps) {
  const [filter, setFilter] = useState<RecordFilter>(() =>
    initialRecordID ? { record_id: initialRecordID } : { status: 'pending' },
  );
  const [pageSize, setPageSize] = useState(settings.default_page_limit);
  const [sort, setSort] = useState<RecordSort>({ sort_by: 'created_at', sort_order: 'desc' });
  const [filterFormKey, setFilterFormKey] = useState(0);
  const [overviewRevision, setOverviewRevision] = useState(0);
  const [services, setServices] = useState<string[]>([]);
  const [servicesError, setServicesError] = useState<string | null>(null);
  const [isFilterDirty, setIsFilterDirty] = useState(false);
  const [offset, setOffset] = useState(0);
  const [total, setTotal] = useState<number | null>(null);
  const [records, setRecords] = useState<ErrorRecord[]>([]);
  const [selectedRecord, setSelectedRecord] = useState<ErrorRecord | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [isBusy, setIsBusy] = useState(false);
  const [bulkAction, setBulkAction] = useState<TaskType | null>(null);
  const [bulkError, setBulkError] = useState<string | null>(null);
  const [bulkTransformer, setBulkTransformer] = useState<Transformer>({});
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [lastUpdated, setLastUpdated] = useState<string | null>(null);
  const [reload, setReload] = useState(0);
  const afterMutationRef = useRef(false);
  const recordToOpenRef = useRef(initialRecordID);
  const refreshRef = useRef<HTMLButtonElement>(null);
  const returnFocusRef = useRef<HTMLButtonElement | null>(null);
  const hadSelectionRef = useRef(false);
  const bulkRequestRef = useRef(false);
  const { tasks, trackTask, dismissTask } = useAsyncTasks(
    handleTaskCompleted,
    settings.request_timeout_ms,
    settings.poll_interval_ms,
  );
  const { jobs, trackJob, dismissJob } = useBulkJobs(
    handleBulkFinished,
    settings.request_timeout_ms,
    settings.poll_interval_ms,
  );
  const isSubmitting = isBusy || bulkAction !== null;

  useEffect(() => {
    onBusyChange(isSubmitting);
    return () => onBusyChange(false);
  }, [isSubmitting, onBusyChange]);

  useEffect(() => {
    const controller = new AbortController();
    setServicesError(null);
    listServices(settings.request_timeout_ms, controller.signal)
      .then((response) => {
        if (!controller.signal.aborted) setServices(response.services);
      })
      .catch(() => {
        if (!controller.signal.aborted)
          setServicesError('Service list could not be updated. Use Refresh to try again.');
      });
    return () => controller.abort();
  }, [overviewRevision, settings.request_timeout_ms]);

  useEffect(() => {
    const controller = new AbortController();
    let active = true;
    setIsLoading(true);
    setError(null);
    listRecords(
      settings.request_timeout_ms,
      { ...filter, ...sort, limit: pageSize, offset },
      controller.signal,
    )
      .then((response) => {
        if (!active) return;
        setTotal(response.total);
        if (afterMutationRef.current && response.records.length === 0 && offset > 0) {
          setRecords([]);
          setOffset(Math.max(0, Math.ceil(response.total / pageSize) - 1) * pageSize);
          return;
        }
        afterMutationRef.current = false;
        setRecords(response.records);
        if (recordToOpenRef.current) {
          const match = response.records.find((record) => record.id === recordToOpenRef.current);
          recordToOpenRef.current = undefined;
          setSelectedRecord(match ?? null);
        } else {
          setSelectedRecord((current) =>
            current
              ? (response.records.find((record) => record.id === current.id) ?? current)
              : null,
          );
        }
        setLastUpdated(new Date().toISOString());
      })
      .catch((cause: unknown) => {
        if (!active || controller.signal.aborted) return;
        setError(cause instanceof Error ? cause.message : 'Unable to load records. Try again.');
      })
      .finally(() => {
        if (active) setIsLoading(false);
      });
    return () => {
      active = false;
      controller.abort();
    };
  }, [filter, sort, pageSize, offset, reload, settings.request_timeout_ms]);

  useEffect(() => {
    if (selectedRecord) {
      hadSelectionRef.current = true;
      return;
    }
    if (!hadSelectionRef.current) return;
    hadSelectionRef.current = false;
    const frame = window.requestAnimationFrame(() => {
      const button = returnFocusRef.current;
      if (button?.isConnected && !button.disabled) button.focus();
      else refreshRef.current?.focus();
    });
    return () => window.cancelAnimationFrame(frame);
  }, [selectedRecord?.id]);

  function applyFilter(next: RecordFilter, limit: number) {
    if (isSubmitting) return;
    setIsLoading(true);
    setSelectedRecord(null);
    setRecords([]);
    setTotal(null);
    setLastUpdated(null);
    setNotice(null);
    setBulkError(null);
    setIsFilterDirty(false);
    afterMutationRef.current = false;
    setFilter(next);
    setPageSize(limit);
    setOffset(0);
  }

  function selectOverviewFilter(next: RecordFilter) {
    applyFilter(next, pageSize);
    setFilterFormKey((value) => value + 1);
  }

  function selectSummary(group: ServiceCauseCount) {
    const { cause_contains: _contains, ...current } = filter;
    selectOverviewFilter({
      ...current,
      service_name: group.service_name,
      cause_exact: group.cause,
    });
  }

  function changePage(nextOffset: number) {
    if (isSubmitting || isLoading) return;
    setIsLoading(true);
    setSelectedRecord(null);
    setRecords([]);
    setLastUpdated(null);
    afterMutationRef.current = false;
    setOffset(nextOffset);
  }

  function changeSort(field: RecordSortField) {
    if (isSubmitting || isLoading) return;
    setIsLoading(true);
    setSelectedRecord(null);
    setRecords([]);
    setLastUpdated(null);
    afterMutationRef.current = false;
    setOffset(0);
    setSort((current) => {
      const ascending =
        current.sort_by === field ? current.sort_order === 'desc' : field === 'service_name';
      return { sort_by: field, sort_order: ascending ? 'asc' : 'desc' };
    });
  }

  function refresh() {
    if (isSubmitting || isLoading) return;
    setIsLoading(true);
    setSelectedRecord(null);
    setReload((value) => value + 1);
    setOverviewRevision((value) => value + 1);
  }

  function reloadAfterMutation() {
    setIsLoading(true);
    afterMutationRef.current = true;
    setReload((value) => value + 1);
    setOverviewRevision((value) => value + 1);
  }

  function handleUpdated(result: StatusResponse) {
    setRecords((current) =>
      current
        .map((record) => (record.id === result.id ? { ...record, status: result.status } : record))
        .filter((record) => !filter.status || record.status === filter.status),
    );
    setSelectedRecord(null);
    setNotice('Record returned to pending.');
    reloadAfterMutation();
  }

  function handleAccepted(taskID: string, recordID: string, type?: TaskType) {
    trackTask(taskID, recordID, type);
    setNotice(`Task ${taskID} queued. Record status will change after completion.`);
  }

  function handleTaskCompleted(task: AsyncTask) {
    const status: Status = task.type === 'resend' ? 'resent' : 'processed';
    setRecords((current) =>
      current
        .map((record) => (record.id === task.record_id ? { ...record, status } : record))
        .filter((record) => !filter.status || record.status === filter.status),
    );
    setSelectedRecord((current) =>
      current?.id === task.record_id ? { ...current, status } : current,
    );
    setNotice(
      `${task.type === 'resend' ? 'Resend' : 'Mark OK'} completed for record ${task.record_id}.`,
    );
    reloadAfterMutation();
  }

  async function startBulk(type: TaskType) {
    if (
      !canWrite ||
      bulkRequestRef.current ||
      isSubmitting ||
      isLoading ||
      isFilterDirty ||
      error ||
      !total
    )
      return;
    bulkRequestRef.current = true;
    setBulkAction(type);
    setBulkError(null);
    try {
      const result = await createBulkJob(
        settings.request_timeout_ms,
        type,
        filter,
        type === 'resend' ? bulkTransformer : undefined,
      );
      trackJob(result.job_id, type);
      setNotice(
        `${type === 'resend' ? 'Async Resend' : 'Async Processed'} queued for all records matching the applied filters. Job ${result.job_id}.`,
      );
    } catch (cause) {
      setBulkError(cause instanceof Error ? cause.message : 'Unable to enqueue bulk action.');
    } finally {
      bulkRequestRef.current = false;
      setBulkAction(null);
    }
  }

  function handleBulkFinished(job: BulkJob) {
    setSelectedRecord(null);
    setNotice(
      `Bulk ${job.type === 'resend' ? 'resend' : 'processed'} finished: ${job.processed_count.toLocaleString()} completed, ${job.failed_count.toLocaleString()} failed, ${job.skipped_count.toLocaleString()} skipped.`,
    );
    reloadAfterMutation();
  }

  const hasNextPage = total !== null && offset + records.length < total;
  const pageNumber = Math.floor(offset / pageSize) + 1;
  const stateLabel = isLoading ? 'Loading' : error ? 'Request failed' : 'Ready';
  const bulkDisabled =
    !canWrite || isSubmitting || isLoading || isFilterDirty || error !== null || !total;

  return (
    <section aria-label="Messages" className="min-w-0 space-y-4">
      <div className="page-heading">
        <div>
          <h1>Message queue</h1>
          <p>Inspect and recover messages from Kafka dead-letter queues.</p>
        </div>
        <button
          ref={refreshRef}
          type="button"
          disabled={isSubmitting || isLoading}
          onClick={refresh}
          className="btn"
          aria-label="Refresh records and summary"
        >
          <RefreshCw size={14} aria-hidden="true" className={isLoading ? 'animate-spin' : ''} />
          Refresh
        </button>
      </div>
      <RecordSummary
        filter={filter}
        requestTimeoutMs={settings.request_timeout_ms}
        refreshRevision={overviewRevision}
        disabled={isSubmitting || isFilterDirty}
        onSelectGroup={selectSummary}
        onSelectService={(service_name) => selectOverviewFilter({ ...filter, service_name })}
      />
      <div className="work-panel min-w-0 border border-line bg-panel">
        <RecordFilters
          key={filterFormKey}
          filter={filter}
          limit={pageSize}
          defaultLimit={settings.default_page_limit}
          maxLimit={settings.max_page_limit}
          disabled={isSubmitting}
          services={services}
          servicesError={servicesError}
          onApply={applyFilter}
          onEdit={() => setIsFilterDirty(true)}
        />
        <TransformerPanel
          value={bulkTransformer}
          onChange={(value) => {
            setBulkTransformer(value);
            setBulkError(null);
          }}
          disabled={!canWrite || isSubmitting}
          scope="bulk"
        />
        <section
          aria-label="Actions for all matching records"
          className="flex flex-wrap items-center justify-between gap-3 border-b border-line bg-input px-4 py-3"
        >
          <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
            <p className="font-semibold">
              {isLoading ? (
                'Searching…'
              ) : (
                <>
                  <span className="font-mono">{total?.toLocaleString() ?? '—'}</span> matching
                  records
                </>
              )}
            </p>
            <span className="text-xs text-muted">All pages · current search</span>
          </div>
          <div className="flex flex-wrap gap-2">
            <button
              type="button"
              disabled={bulkDisabled}
              onClick={() => void startBulk('resend')}
              className="btn border-accent/50 text-accent hover:border-accent"
            >
              <Send size={14} aria-hidden="true" />
              {bulkAction === 'resend'
                ? 'Queueing…'
                : `Async Resend (${total?.toLocaleString() ?? '—'})`}
            </button>
            <button
              type="button"
              disabled={bulkDisabled}
              onClick={() => void startBulk('process_ok')}
              className="btn"
            >
              <Check size={15} aria-hidden="true" />
              {bulkAction === 'process_ok'
                ? 'Queueing…'
                : `Async Processed (${total?.toLocaleString() ?? '—'})`}
            </button>
          </div>
          {!canWrite && (
            <p className="w-full text-xs text-muted">
              Read-only access. You can search and inspect messages; recovery actions require write
              access.
            </p>
          )}
          {bulkError && (
            <p
              role="alert"
              className="w-full break-words border-l-2 border-danger bg-danger/5 px-3 py-2 text-sm text-danger"
            >
              {bulkError}
            </p>
          )}
        </section>
        {notice && (
          <p
            role="status"
            className="break-words border-b border-line bg-accent/5 px-4 py-2 text-xs text-accent"
          >
            {notice}
          </p>
        )}
        <BulkJobs jobs={jobs} onDismiss={dismissJob} />
        <AsyncTasks tasks={tasks} onDismiss={dismissTask} />
        <div className="ledger-tools">
          <div className="ledger-count">
            <h2 className="text-sm font-semibold">Records</h2>
            <span className="text-xs text-muted">{records.length} on this page</span>
          </div>
          <nav aria-label="Record pages" className="flex items-center gap-2">
            <span className="mr-2 text-xs tabular-nums text-muted">
              Page {pageNumber}
              {total !== null && ` / ${Math.max(1, Math.ceil(total / pageSize))}`}
            </span>
            <button
              type="button"
              aria-label="Previous page"
              disabled={isSubmitting || isLoading || offset === 0}
              onClick={() => changePage(Math.max(0, offset - pageSize))}
              className="btn min-h-8 px-2.5 text-xs"
            >
              Prev
            </button>
            <button
              type="button"
              aria-label="Next page"
              disabled={isSubmitting || isLoading || !hasNextPage}
              onClick={() => changePage(offset + pageSize)}
              className="btn min-h-8 px-2.5 text-xs"
            >
              Next
            </button>
          </nav>
        </div>
        {error && (
          <div
            role="alert"
            className="flex flex-wrap items-center justify-between gap-3 border-b border-line border-l-2 border-l-danger bg-danger/5 p-4"
          >
            <div>
              <p className="mb-1 text-sm font-medium text-danger">Records could not be loaded</p>
              <p className="max-w-3xl break-words text-sm">{error}</p>
              {records.length > 0 && (
                <p className="mt-1 text-xs text-muted">Showing the last loaded page.</p>
              )}
            </div>
            <button
              type="button"
              disabled={isSubmitting || isLoading}
              onClick={refresh}
              className="btn"
            >
              Retry
            </button>
          </div>
        )}
        <section aria-label="Error records" aria-busy={isLoading} className="min-w-0">
          <div
            onClickCapture={(event) => {
              if (isSubmitting || isLoading) return;
              if (event.target instanceof Element)
                returnFocusRef.current =
                  event.target.closest('tr')?.querySelector('button') ?? null;
            }}
          >
            <ErrorTable
              records={records}
              selectedId={selectedRecord?.id ?? null}
              sort={sort}
              onSort={changeSort}
              disabled={isSubmitting || isLoading}
              onSelectRecord={(record) => {
                if (!isSubmitting && !isLoading) setSelectedRecord(record);
              }}
            />
          </div>
          {records.length === 0 && (
            <div className="records-empty">
              <span className="empty-icon">
                <Inbox size={21} />
              </span>
              <div>
                <p role="status" aria-live="polite" className="text-sm font-medium">
                  {isLoading
                    ? 'Loading records…'
                    : error
                      ? 'Records are unavailable.'
                      : 'No records match this search.'}
                </p>
                {!isLoading && !error && (
                  <p className="mt-2 text-xs text-muted">
                    {offset > 0
                      ? 'Return to the previous page to inspect earlier results.'
                      : 'Change the filters or refresh for newly received errors.'}
                  </p>
                )}
              </div>
            </div>
          )}
        </section>
        {visible && selectedRecord && (
          <ActionPanel
            key={selectedRecord.id}
            record={selectedRecord}
            canWrite={canWrite}
            requestTimeoutMs={settings.request_timeout_ms}
            onClose={() => setSelectedRecord(null)}
            onUpdated={handleUpdated}
            onAccepted={handleAccepted}
            hasActiveTask={tasks.some(
              (task) => task.record_id === selectedRecord.id && isTaskActive(task),
            )}
            disabled={bulkAction !== null}
            onBusyChange={setIsBusy}
          />
        )}
        <footer className="flex flex-wrap items-center justify-between gap-2 border-t border-line bg-input px-4 py-2 text-xs text-faint">
          <span aria-live="polite">
            {stateLabel}
            {!isLoading && records.length > 0 && ` · Rows ${offset + 1}–${offset + records.length}`}
          </span>
          <span>
            {lastUpdated ? `Updated ${formatDateTime(lastUpdated)}` : 'Awaiting first result'}
          </span>
        </footer>
      </div>
    </section>
  );
}
