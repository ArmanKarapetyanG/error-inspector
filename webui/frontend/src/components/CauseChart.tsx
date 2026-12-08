import { ArrowUpRight } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import type { ServiceCauseCount } from '../types/api';

interface CauseChartProps {
  groups: ServiceCauseCount[];
  disabled: boolean;
  onSelect: (group: ServiceCauseCount) => void;
}

export function CauseChart({ groups, disabled, onSelect }: CauseChartProps) {
  const chart = useRef<HTMLDivElement>(null);
  const [preview, setPreview] = useState<{
    group: ServiceCauseCount;
    center: number;
    above: boolean;
  } | null>(null);
  const [tabStop, setTabStop] = useState(0);
  const peak = Math.max(1, ...groups.map((group) => group.count));
  const current = preview && !disabled && groups.includes(preview.group) ? preview : null;

  const isPreviewOpen = current !== null;
  useEffect(() => {
    if (!isPreviewOpen) return;
    const dismiss = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setPreview(null);
    };
    const onResize = () => setPreview(null);
    document.addEventListener('keydown', dismiss);
    window.addEventListener('resize', onResize);
    return () => {
      document.removeEventListener('keydown', dismiss);
      window.removeEventListener('resize', onResize);
    };
  }, [isPreviewOpen]);

  function show(group: ServiceCauseCount, button: HTMLButtonElement) {
    if (!chart.current || disabled) return;
    const rect = button.getBoundingClientRect();
    setPreview({
      group,
      center: rect.left - chart.current.getBoundingClientRect().left + rect.width / 2,
      above: window.innerHeight - rect.bottom < 225 && rect.top >= 225,
    });
  }

  function select(group: ServiceCauseCount) {
    if (disabled) return;
    setPreview(null);
    setTabStop(0);
    // The search replaces the bars. Keep keyboard focus in the chart during the update.
    chart.current?.focus({ preventScroll: true });
    onSelect(group);
  }

  return (
    <div
      ref={chart}
      className="frequency"
      role="group"
      aria-label="Volume by cause"
      tabIndex={-1}
      onPointerLeave={() => setPreview(null)}
      onBlur={(event) => {
        if (!event.currentTarget.contains(event.relatedTarget)) setPreview(null);
      }}
    >
      <div
        className="cause-bars"
        role="toolbar"
        aria-label="Filter messages by cause"
        onScroll={() => setPreview(null)}
      >
        {groups.map((group, index) => (
          <button
            type="button"
            key={JSON.stringify([group.service_name, group.cause])}
            className="cause-bar"
            disabled={disabled}
            tabIndex={index === Math.min(tabStop, groups.length - 1) ? 0 : -1}
            data-preview={current?.group === group || undefined}
            aria-label={`Filter messages: ${group.service_name || 'Unknown service'}, ${group.cause || '(empty cause)'}, ${group.count.toLocaleString()} messages`}
            onPointerEnter={(event) => {
              if (event.pointerType !== 'touch') show(group, event.currentTarget);
            }}
            onFocus={(event) => {
              setTabStop(index);
              show(group, event.currentTarget);
            }}
            onKeyDown={(event) => {
              let next: number;
              switch (event.key) {
                case 'ArrowRight':
                  next = (index + 1) % groups.length;
                  break;
                case 'ArrowLeft':
                  next = (index + groups.length - 1) % groups.length;
                  break;
                case 'Home':
                  next = 0;
                  break;
                case 'End':
                  next = groups.length - 1;
                  break;
                default:
                  return;
              }
              event.preventDefault();
              event.currentTarget.parentElement?.querySelectorAll('button')[next]?.focus();
            }}
            onClick={() => select(group)}
          >
            <span style={{ height: `${(group.count / peak) * 100}%` }} />
          </button>
        ))}
      </div>
      {current && (
        <>
          <span
            className={`chart-pointer ${current.above ? 'above' : ''}`}
            style={{ left: `clamp(6px, ${current.center}px, calc(100% - 6px))` }}
            aria-hidden="true"
          />
          <div
            className={`chart-preview ${current.above ? 'above' : ''}`}
            style={{
              left: `clamp(0px, calc(${current.center}px - var(--preview-width) / 2), calc(100% - var(--preview-width)))`,
            }}
          >
            <button
              type="button"
              className="chart-preview-card"
              tabIndex={-1}
              onClick={() => select(current.group)}
            >
              <span className="chart-preview-service">
                {current.group.service_name || 'Unknown service'}
              </span>
              <span className="chart-preview-cause">{current.group.cause || '(empty cause)'}</span>
              <span className="chart-preview-foot">
                <span>
                  <strong>{current.group.count.toLocaleString()}</strong> messages
                </span>
                <span className="chart-preview-link">
                  Filter messages <ArrowUpRight size={14} />
                </span>
              </span>
            </button>
          </div>
        </>
      )}
    </div>
  );
}
