import { useCallback, useEffect, useEffectEvent, useState } from 'react';
import { ApiError, getBulkJob } from '../api/client';
import type { BulkJob, TaskStatus, TaskType } from '../types/api';

interface JobReference {
  id: string;
  type: TaskType;
}

export interface TrackedBulkJob extends JobReference {
  status: TaskStatus;
  job?: BulkJob;
  pollError?: string;
  unavailable?: boolean;
}

const storagePrefix = 'error-inspector.bulk-jobs.v1:';
export function useBulkJobs(
  onFinished: (job: BulkJob) => void,
  requestTimeoutMs: number,
  pollIntervalMs: number,
) {
  const [jobs, setJobs] = useState<TrackedBulkJob[]>(restoreJobs);
  const notifyFinished = useEffectEvent(onFinished);
  const activeIDs = JSON.stringify(jobs.filter(isBulkJobActive).map((job) => job.id));

  useEffect(() => {
    function reconcile() {
      const stored = restoreJobs();
      setJobs((current) => {
        const known = new Set(current.map((job) => job.id));
        const added = stored.filter((job) => !known.has(job.id));
        return added.length > 0 ? [...added, ...current] : current;
      });
    }
    function handleStorage(event: StorageEvent) {
      if (event.key === null || event.key.startsWith(storagePrefix)) reconcile();
    }
    window.addEventListener('storage', handleStorage);
    reconcile();
    return () => window.removeEventListener('storage', handleStorage);
  }, []);

  useEffect(() => {
    for (const job of jobs) {
      if (!isBulkJobActive(job)) {
        try {
          localStorage.removeItem(`${storagePrefix}${job.id}`);
        } catch {
          /* Storage is optional. */
        }
      }
    }
  }, [jobs]);

  useEffect(() => {
    const ids: string[] = JSON.parse(activeIDs);
    if (ids.length === 0) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    async function poll() {
      await Promise.all(
        ids.map(async (id) => {
          try {
            const job = await getBulkJob(requestTimeoutMs, id, controller.signal);
            if (controller.signal.aborted) return;
            setJobs((current) =>
              current.map((item) =>
                item.id === id ? { id, type: job.type, status: job.status, job } : item,
              ),
            );
            if (job.status === 'done' || job.status === 'failed') notifyFinished(job);
          } catch (cause) {
            if (controller.signal.aborted) return;
            const unavailable = cause instanceof ApiError && cause.status === 404;
            const pollError =
              cause instanceof Error ? cause.message : 'Unable to read bulk job status.';
            setJobs((current) =>
              current.map((item) => (item.id === id ? { ...item, pollError, unavailable } : item)),
            );
          }
        }),
      );
      if (!controller.signal.aborted) timer = setTimeout(() => void poll(), pollIntervalMs);
    }
    void poll();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [activeIDs, requestTimeoutMs, pollIntervalMs]);

  const trackJob = useCallback((id: string, type: TaskType) => {
    try {
      localStorage.setItem(`${storagePrefix}${id}`, JSON.stringify({ id, type }));
    } catch {
      /* The job remains durable on the server. */
    }
    setJobs((current) =>
      current.some((job) => job.id === id)
        ? current
        : [{ id, type, status: 'pending' }, ...current],
    );
  }, []);

  function dismissJob(id: string) {
    setJobs((current) => current.filter((job) => job.id !== id || isBulkJobActive(job)));
  }

  return { jobs, trackJob, dismissJob };
}

export function isBulkJobActive(job: TrackedBulkJob): boolean {
  return !job.unavailable && (job.status === 'pending' || job.status === 'in_progress');
}

function restoreJobs(): TrackedBulkJob[] {
  const restored: TrackedBulkJob[] = [];
  const seen = new Set<string>();
  try {
    for (let index = 0; index < localStorage.length; index += 1) {
      const key = localStorage.key(index);
      if (!key?.startsWith(storagePrefix)) continue;
      try {
        const value: unknown = JSON.parse(localStorage.getItem(key) ?? 'null');
        if (!isJobReference(value) || seen.has(value.id)) continue;
        seen.add(value.id);
        restored.push({ id: value.id, type: value.type, status: 'pending' });
      } catch {
        /* Ignore malformed references without dropping other jobs. */
      }
    }
  } catch {
    /* Storage may be unavailable. */
  }
  return restored;
}

function isJobReference(value: unknown): value is JobReference {
  return (
    typeof value === 'object' &&
    value !== null &&
    'id' in value &&
    typeof value.id === 'string' &&
    value.id.length > 0 &&
    'type' in value &&
    (value.type === 'resend' || value.type === 'process_ok')
  );
}
