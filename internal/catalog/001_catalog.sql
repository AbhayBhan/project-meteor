CREATE TABLE meteor_tenants (
    id text PRIMARY KEY
);

CREATE TABLE meteor_event_schemas (
    tenant_id text NOT NULL REFERENCES meteor_tenants(id),
    event_type text NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    document jsonb NOT NULL,
    PRIMARY KEY (tenant_id, event_type, version)
);

CREATE TABLE meteor_pipelines (
    tenant_id text NOT NULL,
    id text NOT NULL,
    event_type text NOT NULL,
    schema_version integer NOT NULL,
    draft jsonb NOT NULL,
    active_version integer,
    paused boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, event_type, schema_version),
    FOREIGN KEY (tenant_id, event_type, schema_version)
        REFERENCES meteor_event_schemas(tenant_id, event_type, version),
    CHECK (active_version IS NOT NULL OR NOT paused)
);

CREATE TABLE meteor_pipeline_versions (
    tenant_id text NOT NULL,
    pipeline_id text NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    program jsonb NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, pipeline_id, version),
    FOREIGN KEY (tenant_id, pipeline_id) REFERENCES meteor_pipelines(tenant_id, id)
);

ALTER TABLE meteor_pipelines ADD CONSTRAINT meteor_active_pipeline_version
    FOREIGN KEY (tenant_id, id, active_version) REFERENCES meteor_pipeline_versions(tenant_id, pipeline_id, version);
