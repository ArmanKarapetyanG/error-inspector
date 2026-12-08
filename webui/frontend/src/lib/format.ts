function parseDate(value: string): Date | null {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

export function filterDateRange(from: string, to: string) {
  const start = parseDate(from);
  const end = parseDate(to);
  if ((from && !start) || (to && !end)) return 'Enter a valid date and time.';
  if (start && end && start > end) return 'Start date must not be later than end date.';
  return {
    ...(start && { created_from: start.toISOString() }),
    ...(end && { created_to: end.toISOString() }),
  };
}

export function formatDateTime(value: string): string {
  const date = parseDate(value);
  return date ? `${date.toISOString().slice(0, 19).replace('T', ' ')} UTC` : value;
}

export function formatDate(value: string): string {
  return parseDate(value)?.toISOString().slice(0, 10) ?? value;
}

export function formatTime(value: string): string {
  const date = parseDate(value);
  return date ? `${date.toISOString().slice(11, 19)} UTC` : '—';
}

export function compactID(id: string): string {
  return id.length > 18 ? `${id.slice(0, 8)}…${id.slice(-6)}` : id;
}
