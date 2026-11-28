CREATE TABLE meteor_aggregate_checkpoints (
    consumer_group text NOT NULL,
    topic text NOT NULL,
    partition integer NOT NULL,
    next_offset bigint NOT NULL DEFAULT -1,
    epoch bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, topic, partition)
);

CREATE TABLE meteor_aggregate_keys (
    consumer_group text NOT NULL,
    tenant_id text NOT NULL,
    pipeline_id text NOT NULL,
    pipeline_version integer NOT NULL,
    key text NOT NULL,
    max_event_time timestamptz NOT NULL,
    lateness_seconds integer NOT NULL,
    late_events bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (consumer_group, tenant_id, pipeline_id, pipeline_version, key)
);

CREATE TABLE meteor_aggregate_seen (
    consumer_group text NOT NULL,
    tenant_id text NOT NULL,
    output_id text NOT NULL,
    seen_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, tenant_id, output_id)
);

CREATE TABLE meteor_aggregate_windows (
    consumer_group text NOT NULL,
    tenant_id text NOT NULL,
    pipeline_id text NOT NULL,
    pipeline_version integer NOT NULL,
    key text NOT NULL,
    window_seconds integer NOT NULL,
    window_start timestamptz NOT NULL,
    count bigint NOT NULL,
    sum numeric,
    min numeric,
    max numeric,
    PRIMARY KEY (consumer_group, tenant_id, pipeline_id, pipeline_version, key, window_seconds, window_start)
);

CREATE INDEX meteor_aggregate_recent ON meteor_aggregate_windows (consumer_group,tenant_id,window_start DESC);
