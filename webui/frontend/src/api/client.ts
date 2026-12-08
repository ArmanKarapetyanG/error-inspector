import type {
  AcceptedResponse,
  AsyncTask,
  BulkAcceptedResponse,
  BulkJob,
  HistoryPage,
  HistoryParams,
  ListParams,
  ListResponse,
  RecordFilter,
  RecordSummary,
  Session,
  StatusResponse,
  TaskType,
  Transformer,
} from '../types/api';

const authFailureListeners = new Set<(error: ApiError) => void>();

export class ApiError extends Error {
  readonly status: number;
  readonly taskID?: string;
  readonly isTimeout: boolean;

  constructor(message: string, status = 0, taskID?: string, isTimeout = false) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.taskID = taskID;
    this.isTimeout = isTimeout;
  }
}

export function subscribeAuthFailure(listener: (error: ApiError) => void): () => void {
  authFailureListeners.add(listener);
  return () => {
    authFailureListeners.delete(listener);
  };
}

export function getSession(signal?: AbortSignal): Promise<Session> {
  return request<Session>(null, '/session', { signal: signal ?? null });
}

export function listHistory(
  timeoutMs: number,
  params: HistoryParams,
  signal?: AbortSignal,
): Promise<HistoryPage> {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== '') query.set(key, String(value));
  }
  return request<HistoryPage>(timeoutMs, `/history?${query}`, { signal: signal ?? null });
}

export function listRecords(
  timeoutMs: number,
  params: ListParams = {},
  signal?: AbortSignal,
): Promise<ListResponse> {
  const { limit, offset, sort_by, sort_order, ...filter } = params;
  const query = filterQuery(filter);
  if (limit !== undefined) query.set('limit', String(limit));
  if (offset !== undefined) query.set('offset', String(offset));
  if (sort_by) query.set('sort_by', sort_by);
  if (sort_order) query.set('sort_order', sort_order);
  return request<ListResponse>(timeoutMs, `/records?${query}`, { signal: signal ?? null });
}

export function summarizeRecords(
  timeoutMs: number,
  filter: RecordFilter,
  signal?: AbortSignal,
): Promise<RecordSummary> {
  return request<RecordSummary>(timeoutMs, `/records/summary?${filterQuery(filter)}`, {
    signal: signal ?? null,
  });
}

export function listServices(
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<{ services: string[] }> {
  return request<{ services: string[] }>(timeoutMs, '/services', { signal: signal ?? null });
}

export function createBulkJob(
  timeoutMs: number,
  type: TaskType,
  filter: RecordFilter,
  transformer?: Transformer,
): Promise<BulkAcceptedResponse> {
  const action = type === 'resend' ? 'resend' : 'process';
  return request<BulkAcceptedResponse>(timeoutMs, `/records/bulk/${action}`, {
    method: 'POST',
    body: JSON.stringify({
      filter,
      ...(type === 'resend' ? { transformer: normalizeTransformer(transformer) } : {}),
    }),
  });
}

export function getBulkJob(timeoutMs: number, id: string, signal?: AbortSignal): Promise<BulkJob> {
  return request<BulkJob>(timeoutMs, `/bulk-jobs/${encodeURIComponent(id)}`, {
    signal: signal ?? null,
  });
}

export function resendRecord(
  timeoutMs: number,
  id: string,
  transformer?: Transformer,
): Promise<AcceptedResponse> {
  const normalized = normalizeTransformer(transformer);
  return request<AcceptedResponse>(timeoutMs, `/records/${encodeURIComponent(id)}/resend`, {
    method: 'POST',
    ...(normalized ? { body: JSON.stringify({ transformer: normalized }) } : {}),
  });
}

export function markProcessed(timeoutMs: number, id: string): Promise<AcceptedResponse> {
  return request<AcceptedResponse>(timeoutMs, `/records/${encodeURIComponent(id)}/process`, {
    method: 'POST',
  });
}

export function revertProcessed(timeoutMs: number, id: string): Promise<StatusResponse> {
  return request<StatusResponse>(timeoutMs, `/records/${encodeURIComponent(id)}/revert`, {
    method: 'POST',
  });
}

export function getTask(timeoutMs: number, id: string, signal?: AbortSignal): Promise<AsyncTask> {
  return request<AsyncTask>(timeoutMs, `/tasks/${encodeURIComponent(id)}`, {
    signal: signal ?? null,
  });
}

async function request<T>(
  timeoutMs: number | null,
  path: string,
  init: RequestInit = {},
): Promise<T> {
  const deadline = new AbortController();
  const signal = init.signal ? AbortSignal.any([init.signal, deadline.signal]) : deadline.signal;
  const timeout = timeoutMs === null ? undefined : setTimeout(() => deadline.abort(), timeoutMs);

  try {
    const response = await fetch(`/api${path}`, {
      ...init,
      signal,
      headers: {
        Accept: 'application/json',
        ...(init.body !== undefined ? { 'Content-Type': 'application/json' } : {}),
        ...init.headers,
      },
      cache: 'no-store',
    });

    let body: unknown;
    try {
      body = await response.json();
    } catch (error) {
      if (signal.aborted) throw error;
      throw new ApiError(
        response.ok
          ? 'The server returned an invalid JSON response.'
          : `Request failed (HTTP ${response.status}).`,
        response.status,
      );
    }

    if (!response.ok) {
      const message =
        typeof body === 'object' &&
        body !== null &&
        'error' in body &&
        typeof body.error === 'string' &&
        body.error.trim() !== ''
          ? body.error
          : `Request failed (HTTP ${response.status}).`;
      const taskID =
        typeof body === 'object' &&
        body !== null &&
        'task_id' in body &&
        typeof body.task_id === 'string'
          ? body.task_id
          : undefined;
      throw new ApiError(message, response.status, taskID);
    }

    return body as T;
  } catch (error) {
    if (init.signal?.aborted) throw error;
    if (deadline.signal.aborted) {
      throw new ApiError(
        'Request timed out. Check the record and task status before retrying an action.',
        0,
        undefined,
        true,
      );
    }
    if (error instanceof ApiError) {
      if (error.status === 401 || error.status === 403) {
        for (const listener of authFailureListeners) listener(error);
      }
      throw error;
    }
    throw new ApiError(
      'Unable to reach the server. Refresh the records before retrying an action.',
    );
  } finally {
    clearTimeout(timeout);
  }
}

function filterQuery(filter: RecordFilter): URLSearchParams {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(filter)) {
    if (value !== undefined) query.set(key, value);
  }
  return query;
}

function normalizeTransformer(transformer?: Transformer): Transformer | undefined {
  const payload = transformer?.payload?.trim();
  const headers = transformer?.headers?.trim();
  if (!payload && !headers) return undefined;
  return {
    ...(payload ? { payload } : {}),
    ...(headers ? { headers } : {}),
  };
}
