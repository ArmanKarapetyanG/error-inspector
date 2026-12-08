import { Check, Copy, X, type LucideIcon } from 'lucide-react';
import { useEffect, useId, useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { createPortal } from 'react-dom';

interface InspectorDrawerProps {
  title: string;
  context: string;
  icon: LucideIcon;
  status: ReactNode;
  children: ReactNode;
  footer?: ReactNode;
  closeLabel: string;
  busy?: boolean;
  onClose: () => void;
}

export function InspectorDrawer({
  title,
  context,
  icon: Icon,
  status,
  children,
  footer,
  closeLabel,
  busy,
  onClose,
}: InspectorDrawerProps) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  useLayoutEffect(() => {
    const trigger = document.activeElement;
    const dialog = ref.current;
    dialog?.showModal();
    return () => {
      dialog?.close();
      if (trigger instanceof HTMLElement && trigger.isConnected)
        trigger.focus({ preventScroll: true });
    };
  }, []);

  return createPortal(
    <dialog
      className="inspector-drawer"
      ref={ref}
      aria-labelledby={titleId}
      aria-busy={busy}
      onCancel={(event) => {
        event.preventDefault();
        if (!busy) onClose();
      }}
      onClick={(event) => {
        if (busy || event.target !== event.currentTarget) return;
        const rect = event.currentTarget.getBoundingClientRect();
        if (
          event.clientX < rect.left ||
          event.clientX > rect.right ||
          event.clientY < rect.top ||
          event.clientY > rect.bottom
        )
          onClose();
      }}
    >
      <header className="drawer-head">
        <div className="drawer-context">
          <Icon size={16} aria-hidden="true" />
          {context}
        </div>
        <button
          type="button"
          className="drawer-close"
          aria-label={closeLabel}
          onClick={onClose}
          disabled={busy}
          autoFocus
        >
          <X size={18} />
        </button>
        <div className="drawer-title">
          <h2 id={titleId}>{title}</h2>
          {status}
        </div>
      </header>
      <div className="drawer-content">{children}</div>
      {footer && <footer className="drawer-foot">{footer}</footer>}
    </dialog>,
    document.body,
  );
}

export function CopyValue({ label, value }: { label: string; value: string }) {
  const [feedback, setFeedback] = useState('');
  useEffect(() => {
    if (!feedback) return;
    const timer = window.setTimeout(() => setFeedback(''), 2000);
    return () => window.clearTimeout(timer);
  }, [feedback]);
  return (
    <span className="copy-value">
      <span>{value}</span>
      <button
        type="button"
        title={`Copy ${label}`}
        aria-label={`Copy ${label}`}
        onClick={async () => {
          try {
            await navigator.clipboard.writeText(value);
            setFeedback('Copied');
          } catch {
            setFeedback('Select the value to copy');
          }
        }}
      >
        {feedback === 'Copied' ? <Check size={13} /> : <Copy size={13} />}
      </button>
      <span role="status" className={feedback ? 'copy-feedback' : 'sr-only'}>
        {feedback}
      </span>
    </span>
  );
}
