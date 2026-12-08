-- River's migrator installs the queue before this application schema.
CREATE INDEX inspector_river_job_kind_work_id_idx
	ON river_job (
		kind,
		(args ->> 'id'),
		id DESC
	);

CREATE TABLE error_records (
	id TEXT PRIMARY KEY CHECK (id <> ''),
	topic_name TEXT NOT NULL,
	dlq_topic TEXT NOT NULL CHECK (dlq_topic <> ''),
	partition INTEGER NOT NULL CHECK (partition >= 0),
	offset_num BIGINT NOT NULL CHECK (offset_num >= 0),
	raw_payload BYTEA,
	payload JSONB,
	message_key BYTEA,
	headers JSONB NOT NULL DEFAULT '[]'::jsonb
		CHECK (jsonb_typeof(headers) = 'array'),
	source_group TEXT NOT NULL DEFAULT '',
	retry_topic TEXT NOT NULL DEFAULT '',
	service_name TEXT NOT NULL DEFAULT '',
	error_details TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'pending'
		CHECK (status IN ('pending', 'processed', 'resent')),
	created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
	CONSTRAINT error_records_dlq_topic_partition_offset_num_key UNIQUE (dlq_topic, partition, offset_num)
);

CREATE INDEX error_records_message_key_idx
	ON error_records USING hash (message_key)
	WHERE message_key IS NOT NULL;
CREATE INDEX error_records_cause_idx
	ON error_records USING hash (error_details);
CREATE INDEX error_records_status_idx
	ON error_records (status);
CREATE INDEX error_records_topic_name_idx
	ON error_records (topic_name);
CREATE INDEX error_records_created_at_idx
	ON error_records (created_at DESC, id DESC);
CREATE INDEX error_records_status_topic_name_created_at_idx
	ON error_records (status, topic_name, created_at DESC, id DESC);
CREATE INDEX error_records_service_name_created_at_idx
	ON error_records (service_name, created_at DESC, id DESC);
CREATE INDEX error_records_status_service_name_created_at_idx
	ON error_records (status, service_name, created_at DESC, id DESC);

CREATE TABLE bulk_jobs (
	id TEXT PRIMARY KEY CHECK (id <> ''),
	actor TEXT NOT NULL DEFAULT '',
	type TEXT NOT NULL CHECK (type IN ('resend', 'process_ok')),
	status TEXT NOT NULL DEFAULT 'pending'
		CHECK (status IN ('pending', 'in_progress', 'done', 'failed')),
	filter JSONB NOT NULL,
	payload_expression TEXT NOT NULL DEFAULT '',
	headers_expression TEXT NOT NULL DEFAULT '',
	cursor_topic TEXT NOT NULL DEFAULT '',
	cursor_partition INTEGER NOT NULL DEFAULT -1,
	cursor_offset BIGINT NOT NULL DEFAULT -1,
	matched_count BIGINT NOT NULL DEFAULT 0 CHECK (matched_count >= 0),
	scheduled_count BIGINT NOT NULL DEFAULT 0 CHECK (scheduled_count >= 0),
	processed_count BIGINT NOT NULL DEFAULT 0 CHECK (processed_count >= 0),
	failed_count BIGINT NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
	skipped_count BIGINT NOT NULL DEFAULT 0 CHECK (skipped_count >= 0),
	pending_count BIGINT NOT NULL DEFAULT 0 CHECK (pending_count >= 0),
	scan_complete BOOLEAN NOT NULL DEFAULT FALSE,
	last_error TEXT NOT NULL DEFAULT '',
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX bulk_jobs_active_idx
	ON bulk_jobs (id)
	WHERE status IN ('pending', 'in_progress');

CREATE TABLE bulk_job_boundaries (
	bulk_job_id TEXT NOT NULL REFERENCES bulk_jobs (id) ON DELETE CASCADE,
	dlq_topic TEXT NOT NULL,
	partition INTEGER NOT NULL,
	max_offset BIGINT NOT NULL,
	PRIMARY KEY (bulk_job_id, dlq_topic, partition)
);

CREATE TABLE async_tasks (
	id TEXT PRIMARY KEY CHECK (id <> ''),
	actor TEXT NOT NULL DEFAULT '',
	record_id TEXT NOT NULL,
	bulk_job_id TEXT,
	type TEXT NOT NULL CHECK (type IN ('resend', 'process_ok')),
	status TEXT NOT NULL DEFAULT 'pending'
		CHECK (status IN ('pending', 'in_progress', 'done', 'failed')),
	payload_expression TEXT NOT NULL DEFAULT '',
	headers_expression TEXT NOT NULL DEFAULT '',
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
	last_error TEXT NOT NULL DEFAULT '',
	CONSTRAINT async_tasks_record_id_fkey FOREIGN KEY (record_id) REFERENCES error_records (id),
	CONSTRAINT async_tasks_bulk_job_id_fkey FOREIGN KEY (bulk_job_id) REFERENCES bulk_jobs (id)
);

CREATE UNIQUE INDEX async_tasks_record_id_key
	ON async_tasks (record_id)
	WHERE status IN ('pending', 'in_progress');
CREATE INDEX async_tasks_bulk_job_id_status_idx
	ON async_tasks (bulk_job_id, status)
	WHERE bulk_job_id IS NOT NULL;

CREATE TABLE dlq_history (
	id BIGSERIAL PRIMARY KEY,
	kind TEXT NOT NULL CHECK (kind IN ('action', 'request')),
	actor TEXT NOT NULL,
	action TEXT NOT NULL CHECK (action IN ('resend', 'process_ok', 'revert')),
	record_id TEXT NOT NULL DEFAULT '',
	service_name TEXT NOT NULL DEFAULT '',
	topic_name TEXT NOT NULL DEFAULT '',
	cause TEXT NOT NULL DEFAULT '',
	from_status TEXT NOT NULL DEFAULT '',
	to_status TEXT NOT NULL DEFAULT '',
	successful BOOLEAN NOT NULL DEFAULT TRUE,
	task_id TEXT,
	job_id TEXT,
	last_error TEXT NOT NULL DEFAULT '',
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX dlq_history_kind_id_idx
	ON dlq_history (kind, id DESC);
CREATE INDEX dlq_history_kind_action_id_idx
	ON dlq_history (kind, action, id DESC);
CREATE INDEX dlq_history_record_id_id_idx
	ON dlq_history (record_id, id DESC);
CREATE INDEX dlq_history_created_at_idx
	ON dlq_history (created_at DESC);
