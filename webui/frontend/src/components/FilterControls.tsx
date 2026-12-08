import { CalendarDays, ChevronDown, RotateCcw, SlidersHorizontal } from 'lucide-react';
import { useId } from 'react';

interface FilterHeadingProps<T extends string> {
  label: string;
  options: ReadonlyArray<readonly [T, string]>;
  value: T;
  onChange: (value: T) => void;
}

export function FilterHeading<T extends string>({
  label,
  options,
  value,
  onChange,
}: FilterHeadingProps<T>) {
  const name = useId();
  return (
    <div className="query-heading">
      <h2>
        <SlidersHorizontal size={17} aria-hidden="true" /> Filters
      </h2>
      <fieldset className="status-switch">
        <legend className="sr-only">{label}</legend>
        {options.map(([option, title]) => (
          <label key={option}>
            <input
              type="radio"
              name={name}
              value={option}
              checked={value === option}
              onChange={() => onChange(option)}
            />
            <span>{title}</span>
          </label>
        ))}
      </fieldset>
    </div>
  );
}

interface FilterOptionsProps {
  panelID: string;
  expanded: boolean;
  count: number;
  onToggle: () => void;
  onReset: () => void;
}

export function FilterOptions({ panelID, expanded, count, onToggle, onReset }: FilterOptionsProps) {
  return (
    <div className="query-options">
      <button
        type="button"
        aria-expanded={expanded}
        aria-controls={panelID}
        onClick={onToggle}
        className="query-toggle"
      >
        <ChevronDown size={15} aria-hidden="true" /> Advanced filters
        {count > 0 && <b>{count}</b>}
      </button>
      <button type="button" className="query-reset" onClick={onReset}>
        <RotateCcw size={13} aria-hidden="true" /> Reset
      </button>
    </div>
  );
}

interface TimeWindowProps {
  from: string;
  until: string;
  onFromChange: (value: string) => void;
  onUntilChange: (value: string) => void;
}

export function TimeWindow({ from, until, onFromChange, onUntilChange }: TimeWindowProps) {
  return (
    <section className="query-dates">
      <header>
        <h3>
          <CalendarDays size={15} aria-hidden="true" /> Time window
        </h3>
        <small>{Intl.DateTimeFormat().resolvedOptions().timeZone}</small>
      </header>
      <div className="query-pair">
        <label className="field-label">
          <span>From</span>
          <input
            type="datetime-local"
            step="1"
            value={from}
            onChange={(event) => onFromChange(event.target.value)}
            className="field"
          />
        </label>
        <label className="field-label">
          <span>Until</span>
          <input
            type="datetime-local"
            step="1"
            value={until}
            onChange={(event) => onUntilChange(event.target.value)}
            className="field"
          />
        </label>
      </div>
    </section>
  );
}
