import { ChevronDown, type LucideIcon } from 'lucide-react';
import type { ReactNode } from 'react';
import type { TaskStatus } from '../types/api';

interface ActivityGroupProps {
  name: string;
  icon: LucideIcon;
  items: ReadonlyArray<{ status: TaskStatus; unavailable?: boolean; pollError?: string }>;
  children: ReactNode;
}

export function ActivityGroup({ name, icon: Icon, items, children }: ActivityGroupProps) {
  const counts = { active: 0, done: 0, failed: 0, unavailable: 0 };
  for (const item of items) {
    const group = item.unavailable
      ? 'unavailable'
      : item.status === 'done' || item.status === 'failed'
        ? item.status
        : 'active';
    counts[group]++;
  }
  const { active, done, failed, unavailable } = counts;
  const pollingError = items.some((item) => item.pollError && !item.unavailable);
  return (
    <details className="activity-group">
      <summary>
        <Icon size={16} aria-hidden="true" />
        <strong>{name}</strong>
        <span className="activity-counts" aria-live="polite">
          {active > 0 && <span className="text-accent">{active} active</span>}
          {done > 0 && <span>{done} completed</span>}
          {failed > 0 && <span className="text-danger">{failed} failed</span>}
          {unavailable > 0 && <span className="text-danger">{unavailable} unavailable</span>}
          {pollingError && <span className="text-danger">Status check failed</span>}
        </span>
        <ChevronDown size={14} className="activity-chevron" />
      </summary>
      <div className="activity-list">{children}</div>
    </details>
  );
}
