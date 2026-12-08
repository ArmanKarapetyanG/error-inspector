import { Braces, ChevronDown } from 'lucide-react';
import { useId } from 'react';
import type { Transformer } from '../types/api';

interface TransformerPanelProps {
  value: Transformer;
  onChange: (value: Transformer) => void;
  disabled?: boolean;
  scope: 'record' | 'bulk';
}

export function TransformerPanel({
  value,
  onChange,
  disabled = false,
  scope,
}: TransformerPanelProps) {
  const id = useId();
  const hasPayload = Boolean(value.payload?.trim());
  const hasHeaders = Boolean(value.headers?.trim());
  const hasChanges = hasPayload || hasHeaders;
  const activeLabel =
    hasPayload && hasHeaders ? 'Payload + headers' : hasPayload ? 'Payload' : 'Headers';

  return (
    <details className="transform-panel min-w-0 border-b border-line bg-panel">
      <summary>
        <span className="transform-toggle">
          <Braces size={16} aria-hidden="true" />
          Transform before resend
          <ChevronDown size={14} aria-hidden="true" />
        </span>
        <span className={hasChanges ? 'text-xs font-medium text-accent' : 'text-xs text-muted'}>
          {hasChanges ? activeLabel : 'Original message'}
        </span>
      </summary>
      <div className="space-y-3 border-t border-line p-4">
        <div className="flex items-start justify-between gap-3">
          <p className="max-w-3xl text-xs leading-5 text-muted">
            {scope === 'bulk'
              ? 'Applies to each message in this search when you choose Async Resend.'
              : 'Applies only when you resend this record.'}{' '}
            Only the sent copy changes. The stored record stays unchanged.
          </p>
          <button
            type="button"
            disabled={disabled || (!value.payload && !value.headers)}
            onClick={() => onChange({})}
            className="btn min-h-7 px-2 py-1 text-xs"
          >
            Clear
          </button>
        </div>
        <div className={`grid min-w-0 gap-3 ${scope === 'bulk' ? 'md:grid-cols-2' : ''}`}>
          <label className="field-label">
            <span>Payload JSONata</span>
            <textarea
              value={value.payload ?? ''}
              onChange={(event) => onChange({ ...value, payload: event.target.value })}
              disabled={disabled}
              rows={3}
              spellCheck={false}
              autoCapitalize="off"
              autoCorrect="off"
              aria-describedby={`${id}-payload-hint`}
              placeholder="Leave empty to keep the payload"
              className="field block h-auto min-h-24 resize-y py-2 font-mono text-xs leading-5"
            />
            <span id={`${id}-payload-hint`} className="block font-normal text-faint">
              Input: message body. Expression output replaces the payload.
            </span>
          </label>
          <label className="field-label">
            <span>Headers JSONata</span>
            <textarea
              value={value.headers ?? ''}
              onChange={(event) => onChange({ ...value, headers: event.target.value })}
              disabled={disabled}
              rows={3}
              spellCheck={false}
              autoCapitalize="off"
              autoCorrect="off"
              aria-describedby={`${id}-headers-hint`}
              placeholder="Leave empty to keep the headers"
              className="field block h-auto min-h-24 resize-y py-2 font-mono text-xs leading-5"
            />
            <span id={`${id}-headers-hint`} className="block font-normal text-faint">
              Input: header names and values. Return an object with the new headers.
            </span>
          </label>
        </div>
      </div>
    </details>
  );
}
