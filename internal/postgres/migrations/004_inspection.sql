CREATE TABLE meteor_event_outcomes (
    tenant_id text NOT NULL,
    event_id text NOT NULL,
    output_id text NOT NULL DEFAULT '',
    pipeline_id text NOT NULL DEFAULT '',
    pipeline_version integer NOT NULL DEFAULT 0,
    kind text NOT NULL CHECK (kind IN ('processed','filtered','failed')),
    error_code text NOT NULL DEFAULT '',
    source_topic text NOT NULL,
    source_partition integer NOT NULL,
    source_offset bigint NOT NULL,
    outcome_topic text NOT NULL,
    outcome_partition integer NOT NULL,
    outcome_offset bigint NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (outcome_topic,outcome_partition,outcome_offset)
);

CREATE INDEX meteor_event_history ON meteor_event_outcomes (tenant_id,event_id,observed_at DESC);
CREATE INDEX meteor_event_rate ON meteor_event_outcomes (observed_at DESC);
CREATE INDEX meteor_event_recent_failures ON meteor_event_outcomes (tenant_id,observed_at DESC) WHERE kind='failed';
CREATE INDEX meteor_delivery_completed ON meteor_delivery_jobs (completed_at DESC) WHERE completed_at IS NOT NULL;
