import { useEffect, useEffectEvent, useState } from 'react';

export function useAutoFilterDraft<T>(
  initial: T | (() => T),
  onApply: (draft: T) => void,
  disabled = false,
) {
  const [draft, setDraft] = useState(initial);
  const [timing, setTiming] = useState<'immediate' | 'debounced' | null>(null);
  const apply = useEffectEvent(onApply);

  useEffect(() => {
    if (!timing || disabled) return;
    function commit() {
      apply(draft);
      setTiming(null);
    }
    if (timing === 'immediate') {
      commit();
      return;
    }
    const timer = window.setTimeout(commit, 350);
    return () => window.clearTimeout(timer);
  }, [draft, timing, disabled]);

  function update(next: T, timing: 'immediate' | 'debounced') {
    setDraft(next);
    setTiming(timing);
  }
  return [draft, update] as const;
}
