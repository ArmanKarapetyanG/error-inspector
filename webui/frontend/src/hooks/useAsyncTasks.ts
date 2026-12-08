import { useCallback, useEffect, useEffectEvent, useState } from 'react';
import { ApiError, getTask } from '../api/client';
import type { AsyncTask, TaskStatus, TaskType } from '../types/api';

interface TaskReference {
  id: string;
  record_id: string;
  type?: TaskType;
}

export interface TrackedTask extends TaskReference {
  status: TaskStatus;
  attempts: number;
  last_error: string;
  next_attempt_at?: string;
  pollError?: string;
  unavailable?: boolean;
}

const storagePrefix = 'error-inspector.active-tasks.v1:';
export function useAsyncTasks(
  onCompleted: (task: AsyncTask) => void,
  requestTimeoutMs: number,
  pollIntervalMs: number,
) {
  const [tasks, setTasks] = useState<TrackedTask[]>(restoreTasks);
  const notifyCompleted = useEffectEvent(onCompleted);
  const activeIDs = JSON.stringify(tasks.filter(isTaskActive).map((task) => task.id));

  useEffect(() => {
    function reconcileStorage() {
      const stored = restoreTasks();
      setTasks((current) => {
        const known = new Set(current.map((task) => task.id));
        const added = stored.filter((task) => !known.has(task.id));
        return added.length > 0 ? [...added, ...current] : current;
      });
    }

    function handleStorage(event: StorageEvent) {
      if (event.key === null || event.key.startsWith(storagePrefix)) {
        reconcileStorage();
      }
    }

    window.addEventListener('storage', handleStorage);
    reconcileStorage();
    return () => window.removeEventListener('storage', handleStorage);
  }, []);

  useEffect(() => {
    for (const task of tasks) {
      if (!isTaskActive(task)) removeStorageItem(`${storagePrefix}${task.id}`);
    }
  }, [tasks]);

  useEffect(() => {
    const ids: string[] = JSON.parse(activeIDs);
    if (ids.length === 0) return;

    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;

    async function poll() {
      await Promise.all(
        ids.map(async (id) => {
          try {
            const task = await getTask(requestTimeoutMs, id, controller.signal);
            if (controller.signal.aborted) return;
            setTasks((current) => current.map((item) => (item.id === id ? { ...task } : item)));
            if (task.status === 'done') notifyCompleted(task);
          } catch (cause) {
            if (controller.signal.aborted) return;
            const unavailable = cause instanceof ApiError && cause.status === 404;
            const pollError =
              cause instanceof Error ? cause.message : 'Unable to read task status.';
            setTasks((current) =>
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

  const trackTask = useCallback((id: string, recordID: string, type?: TaskType) => {
    persistTask({ id, record_id: recordID, type });
    setTasks((current) => {
      if (current.some((task) => task.id === id)) return current;
      return [
        { id, record_id: recordID, type, status: 'pending', attempts: 0, last_error: '' },
        ...current,
      ];
    });
  }, []);

  function dismissTask(id: string) {
    setTasks((current) => current.filter((task) => task.id !== id || isTaskActive(task)));
  }

  return { tasks, trackTask, dismissTask };
}

export function isTaskActive(task: TrackedTask): boolean {
  return !task.unavailable && (task.status === 'pending' || task.status === 'in_progress');
}

function restoreTasks(): TrackedTask[] {
  try {
    const stored: unknown[] = [];
    for (let index = 0; index < localStorage.length; index += 1) {
      const key = localStorage.key(index);
      if (key?.startsWith(storagePrefix)) stored.push(readStorageItem(key));
    }
    const seen = new Set<string>();
    return stored.filter(isTaskReference).flatMap((task) => {
      if (seen.has(task.id)) return [];
      seen.add(task.id);
      return [
        {
          id: task.id,
          record_id: task.record_id,
          type: task.type,
          status: 'pending',
          attempts: 0,
          last_error: '',
        },
      ];
    });
  } catch {
    return [];
  }
}

function persistTask({ id, record_id, type }: TaskReference) {
  try {
    localStorage.setItem(`${storagePrefix}${id}`, JSON.stringify({ id, record_id, type }));
  } catch {
    // Browser storage may be disabled; queued work still lives in the server database.
  }
}

function readStorageItem(key: string): unknown {
  try {
    return JSON.parse(localStorage.getItem(key) ?? 'null');
  } catch {
    return null;
  }
}

function removeStorageItem(key: string) {
  try {
    localStorage.removeItem(key);
  } catch {
    // Storage is optional for the running application.
  }
}

function isTaskReference(value: unknown): value is TaskReference {
  return (
    typeof value === 'object' &&
    value !== null &&
    'id' in value &&
    typeof value.id === 'string' &&
    value.id.length > 0 &&
    'record_id' in value &&
    typeof value.record_id === 'string' &&
    value.record_id.length > 0 &&
    (!('type' in value) || value.type === 'resend' || value.type === 'process_ok')
  );
}
