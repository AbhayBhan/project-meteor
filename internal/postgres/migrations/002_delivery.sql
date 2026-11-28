CREATE TABLE meteor_destinations (
    tenant_id text NOT NULL REFERENCES meteor_tenants(id),
    route text NOT NULL,
    revision bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    configured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    settings jsonb NOT NULL
);

CREATE INDEX meteor_destination_versions ON meteor_destinations (tenant_id, route, configured_at DESC, revision DESC);

CREATE TABLE meteor_delivery_jobs (
    tenant_id text NOT NULL REFERENCES meteor_tenants(id),
    id text NOT NULL,
    event_id text NOT NULL,
    output_id text NOT NULL,
    route text NOT NULL,
    destination_revision bigint REFERENCES meteor_destinations(revision),
    body jsonb,
    state text NOT NULL CHECK (state IN ('pending','running','retrying','delivered','accepted','failed')),
    attempts smallint NOT NULL DEFAULT 0,
    max_attempts smallint NOT NULL CHECK (max_attempts BETWEEN 1 AND 10),
    lease bigint NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    error_code text NOT NULL DEFAULT '',
    remote_status integer NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX meteor_delivery_due ON meteor_delivery_jobs (available_at, id) WHERE state IN ('pending','retrying','running');
CREATE INDEX meteor_delivery_event ON meteor_delivery_jobs (tenant_id,event_id,id);
