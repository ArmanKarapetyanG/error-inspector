export type Status = 'pending' | 'processed' | 'resent';

export type TaskType = 'resend' | 'process_ok';

export type TaskStatus = 'pending' | 'in_progress' | 'done' | 'failed';

export interface Session {
  authenticated: boolean;
  can_write: boolean;
  subject: string;
  username: string;
  email: string;
  display_name: string;
  settings: SessionSettings;
}

export interface SessionSettings {
  default_page_limit: number;
  max_page_limit: number;
  history_page_limit: number;
  max_history_page_limit: number;
  request_timeout_ms: number;
  poll_interval_ms: number;
  max_previous_history_pages: number;
}

export type HistoryView = 'activity' | 'action' | 'request';
export type HistoryAction = TaskType | 'revert';

export interface RiverHistoryEvent {
  job_id: string;
  event: 'enqueued' | 'started' | 'attempt_error' | 'completed' | 'cancelled' | 'discarded';
  attempt?: number;
}

export interface HistoryFilter {
  actor?: string;
  action?: HistoryAction;
  record_id?: string;
  created_from?: string;
  created_to?: string;
}

export interface HistoryParams extends HistoryFilter {
  kind: HistoryView;
  before?: string;
  limit?: number;
}

export type HistoryEntry = {
  id: string;
  actor: string;
  action: HistoryAction;
  record_id: string;
  service_name: string;
  topic: string;
  cause: string;
  from_status: string;
  to_status: string;
  successful: boolean;
  task_id: string;
  job_id: string;
  created_at: string;
  updated_at: string;
  filter: RecordFilter;
  transformer: Transformer;
  last_error: string;
  matched_count?: number;
  processed_count?: number;
  failed_count?: number;
  pending_count?: number;
} & (
  | { kind: 'action'; status: TaskStatus; river?: never }
  | { kind: 'request'; status: TaskStatus | ''; river?: never }
  | { kind: 'river'; status: TaskStatus; river: RiverHistoryEvent }
);

export interface HistoryPage {
  items: HistoryEntry[];
  next_cursor: string;
}

export interface Transformer {
  payload?: string;
  headers?: string;
}

export interface AcceptedResponse {
  status: 'accepted';
  task_id: string;
}

export interface AsyncTask {
  id: string;
  record_id: string;
  type: TaskType;
  status: TaskStatus;
  attempts: number;
  last_error: string;
  created_at: string;
  updated_at: string;
  next_attempt_at: string;
  transformer?: Transformer;
}

export type JsonValue =
  string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue };

export interface RecordHeader {
  key: string;
  key_encoding: 'utf8' | 'base64';
  value: string | null;
  value_encoding: 'utf8' | 'base64';
}

export interface ErrorRecord {
  id: string;
  topic: string;
  partition: number;
  offset: number;
  payload: JsonValue;
  payload_encoding?: 'json' | 'base64';
  headers: RecordHeader[];
  dlq_topic?: string;
  error_details: string;
  status: Status;
  created_at: string;
  service_name: string;
  operation_id: string;
}

export interface ListResponse {
  records: ErrorRecord[];
  limit: number;
  offset: number;
  total: number;
}

export interface StatusResponse {
  id: string;
  status: Status;
}

export interface RecordFilter {
  status?: Status;
  service_name?: string;
  topic?: string;
  record_id?: string;
  operation_id?: string;
  cause_contains?: string;
  cause_exact?: string;
  data_contains?: string;
  created_from?: string;
  created_to?: string;
}

export type RecordSortField = 'created_at' | 'service_name';
export type SortOrder = 'asc' | 'desc';

export interface RecordSort {
  sort_by: RecordSortField;
  sort_order: SortOrder;
}

export interface ListParams extends RecordFilter {
  limit?: number;
  offset?: number;
  sort_by?: RecordSortField;
  sort_order?: SortOrder;
}

export interface ServiceCauseCount {
  service_name: string;
  cause: string;
  count: number;
}

export interface RecordSummary {
  total: number;
  group_count: number;
  groups: ServiceCauseCount[];
}

export interface BulkAcceptedResponse {
  status: 'accepted';
  job_id: string;
}

export interface BulkJob {
  id: string;
  type: TaskType;
  status: TaskStatus;
  filter: RecordFilter;
  created_at: string;
  updated_at: string;
  matched_count: number;
  scheduled_count: number;
  processed_count: number;
  failed_count: number;
  skipped_count: number;
  pending_count: number;
  scan_complete: boolean;
  last_error: string;
  transformer?: Transformer;
}
