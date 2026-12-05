import { useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { ActionButton } from '../action-button';
import { adminRequest, catalogIDPattern, schemaKey } from './api';
import type { Draft, Pipeline, Program, SchemaEntry } from './api';
import { initialDraftFields, buildProgram } from './pipeline-draft';
import type { PipelineDraftFields } from './pipeline-draft';

type PipelineEditorProps = {
  token: string;
  tenantPath: string;
  pipeline?: Pipeline;
  schemas: SchemaEntry[];
  existingIDs: string[];
  onChange: (pipeline: Pipeline, message: string) => void;
  clearNotice: () => void;
  readOnly: boolean;
};

export function PipelineEditor({
  token,
  tenantPath,
  pipeline,
  schemas,
  existingIDs,
  onChange,
  clearNotice,
  readOnly,
}: PipelineEditorProps) {
  const [form, setForm] = useState(() => initialDraftFields(pipeline));
  const [saved, setSaved] = useState(() => initialDraftFields(pipeline));
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  const nextMapping = useRef(form.mappings.length);

  const edited = JSON.stringify(form) !== JSON.stringify(saved);

  function update<K extends keyof PipelineDraftFields>(field: K, value: PipelineDraftFields[K]) {
    setForm((current) => ({ ...current, [field]: value }));
    clearNotice();
  }

  function updateMapping(id: number, field: 'input' | 'output', value: string) {
    update(
      'mappings',
      form.mappings.map((entry) => (entry.id === id ? { ...entry, [field]: value } : entry)),
    );
  }

  async function run(task: string, action: () => Promise<void>) {
    if (busy) return;

    setBusy(task);
    setError('');
    clearNotice();

    try {
      await action();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'The pipeline change could not be saved.');
    } finally {
      setBusy('');
    }
  }

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    void run('save', async () => {
      const id = form.id.trim();
      if (!catalogIDPattern.test(id))
        throw new Error('Enter a lowercase pipeline ID of up to 64 characters.');
      if (!pipeline && existingIDs.includes(id))
        throw new Error('A pipeline with that ID already exists. Select it to edit its draft.');

      const schema = schemas.find((entry) => schemaKey(entry) === form.schema);
      const binding =
        pipeline ?? (schema && { event_type: schema.event_type, schema_version: schema.version });
      if (!binding) throw new Error('Choose a registered event schema.');

      const draft: Draft = {
        event_type: binding.event_type,
        schema_version: binding.schema_version,
        program: buildProgram(form),
      };

      await adminRequest(token, `${tenantPath}/pipelines/${encodeURIComponent(id)}`, {
        method: 'PUT',
        body: draft,
      });

      setSaved(form);
      onChange(
        { id, ...draft, active_version: pipeline?.active_version ?? null, paused: pipeline?.paused ?? false },
        `Saved draft for ${id}.`,
      );
    });
  }

  function control(operation: 'publish' | 'pause' | 'resume') {
    if (!pipeline || (operation === 'publish' && edited)) return;

    void run(operation, async () => {
      const endpoint = `${tenantPath}/pipelines/${encodeURIComponent(pipeline.id)}/${operation}`;
      if (operation === 'publish') {
        const { version } = await adminRequest<{ version: number }>(token, endpoint, { method: 'POST' });
        onChange({ ...pipeline, active_version: version }, `Published version ${version} of ${pipeline.id}.`);
        return;
      }

      await adminRequest(token, endpoint, { method: 'POST' });
      onChange(
        { ...pipeline, paused: operation === 'pause' },
        operation === 'pause'
          ? `Paused ${pipeline.id}. New events for this pipeline will be rejected until it resumes.`
          : `Resumed ${pipeline.id}.`,
      );
    });
  }

  return (
    <>
      <div className="editor-heading">
        <div>
          <h2>{pipeline?.id ?? 'New pipeline'}</h2>
          <p className="hint">
            {pipeline?.active_version
              ? `${pipeline.paused ? 'Paused' : 'Active'} · Version ${pipeline.active_version}`
              : 'Pipeline draft'}
          </p>
        </div>
        {!readOnly && pipeline?.active_version != null && (
          <ActionButton
            className="secondary"
            type="button"
            disabled={Boolean(busy)}
            busy={busy === 'pause' || busy === 'resume'}
            busyLabel={pipeline.paused ? 'Resuming…' : 'Pausing…'}
            onClick={() => control(pipeline.paused ? 'resume' : 'pause')}
          >
            {pipeline.paused ? 'Resume pipeline' : 'Pause pipeline'}
          </ActionButton>
        )}
      </div>
      <form onSubmit={save} className="editor-form">
        <fieldset className="editor-block" disabled={Boolean(busy) || readOnly}>
          <div className="fields-row">
            <label className="field">
              Pipeline ID
              <input
                value={form.id}
                onChange={(event) => update('id', event.target.value)}
                maxLength={64}
                required
                readOnly={Boolean(pipeline)}
                placeholder="order-archive"
              />
            </label>
            {pipeline ? (
              <label className="field">
                Event schema
                <input value={`${pipeline.event_type} · v${pipeline.schema_version}`} readOnly />
              </label>
            ) : (
              <label className="field">
                Event schema
                <select
                  value={form.schema}
                  onChange={(event) => update('schema', event.target.value)}
                  required
                >
                  <option value="">Choose a schema</option>
                  {schemas.map((schema) => (
                    <option key={schemaKey(schema)} value={schemaKey(schema)}>
                      {schema.event_type} · v{schema.version}
                    </option>
                  ))}
                </select>
              </label>
            )}
          </div>
          {!pipeline && schemas.length === 0 && <p className="hint">Register an event schema first.</p>}
          <section className="operation" aria-labelledby="filter-title">
            <div className="operation-heading">
              <h3 id="filter-title">Filter</h3>
              <label className="toggle">
                <input
                  type="checkbox"
                  checked={form.filterEnabled}
                  onChange={(event) => update('filterEnabled', event.target.checked)}
                />
                Enable filter
              </label>
            </div>
            {form.filterEnabled && (
              <div className="fields-row">
                <label className="field">
                  Filter field
                  <input
                    value={form.filterField}
                    onChange={(event) => update('filterField', event.target.value)}
                    placeholder="status"
                    required
                  />
                </label>
                <label className="field">
                  Equals
                  <input
                    value={form.filterValue}
                    onChange={(event) => update('filterValue', event.target.value)}
                    placeholder="confirmed"
                  />
                </label>
              </div>
            )}
          </section>
          <section className="operation" aria-labelledby="mapping-title">
            <div className="operation-heading">
              <h3 id="mapping-title">Field mapping</h3>
              <button
                className="secondary compact"
                type="button"
                disabled={form.mappings.length >= 32}
                onClick={() =>
                  update('mappings', [...form.mappings, { id: nextMapping.current++, input: '', output: '' }])
                }
              >
                Add mapping
              </button>
            </div>
            {form.mappings.length === 0 && (
              <p className="hint">The pipeline keeps the incoming payload fields.</p>
            )}
            {form.mappings.map((mapping) => (
              <div className="mapping-row" key={mapping.id}>
                <label className="field">
                  Input field
                  <input
                    value={mapping.input}
                    onChange={(event) => updateMapping(mapping.id, 'input', event.target.value)}
                    required
                  />
                </label>
                <label className="field">
                  Output field
                  <input
                    value={mapping.output}
                    onChange={(event) => updateMapping(mapping.id, 'output', event.target.value)}
                    required
                  />
                </label>
                <button
                  className="secondary compact"
                  type="button"
                  aria-label={`Remove mapping ${mapping.output || mapping.id + 1}`}
                  onClick={() =>
                    update(
                      'mappings',
                      form.mappings.filter(({ id }) => id !== mapping.id),
                    )
                  }
                >
                  Remove
                </button>
              </div>
            ))}
          </section>
          <section className="operation">
            <label className="field">
              Routes
              <input
                value={form.routes}
                onChange={(event) => update('routes', event.target.value)}
                placeholder="archive, notifications"
                required={!form.aggregateEnabled}
              />
            </label>
            <p className="hint">Separate logical route names with commas.</p>
          </section>
          <section className="operation" aria-labelledby="aggregate-title">
            <div className="operation-heading">
              <h3 id="aggregate-title">Aggregation</h3>
              <label className="toggle">
                <input
                  type="checkbox"
                  checked={form.aggregateEnabled}
                  onChange={(event) => update('aggregateEnabled', event.target.checked)}
                />
                Enable aggregation
              </label>
            </div>
            {form.aggregateEnabled && (
              <>
                <div className="fields-row">
                  <label className="field">
                    Grouping field
                    <input
                      value={form.aggregateKey}
                      onChange={(event) => update('aggregateKey', event.target.value)}
                      placeholder="currency"
                      required
                    />
                  </label>
                  <label className="field">
                    Numeric field
                    <input
                      value={form.aggregateValue}
                      onChange={(event) => update('aggregateValue', event.target.value)}
                      placeholder="Optional for counts"
                    />
                  </label>
                </div>
                <div className="fields-row">
                  <label className="field">
                    Allowed lateness in seconds
                    <input
                      type="number"
                      min={0}
                      max={3600}
                      value={form.lateness}
                      onChange={(event) => update('lateness', event.target.value)}
                      required
                    />
                  </label>
                </div>
                <p className="hint">Uses transformed fields and 1-minute, 5-minute and 1-hour windows.</p>
              </>
            )}
          </section>
          {error && (
            <p className="notice error" role="alert">
              {error}
            </p>
          )}
          {!readOnly && (
            <div className="form-actions">
              <ActionButton type="submit" disabled={Boolean(pipeline) && !edited} busy={busy === 'save'} busyLabel="Saving draft…">
                Save draft
              </ActionButton>
              {pipeline && (
                <ActionButton
                  className="secondary"
                  type="button"
                  disabled={edited}
                  busy={busy === 'publish'}
                  busyLabel="Publishing…"
                  onClick={() => control('publish')}
                >
                  Publish version
                </ActionButton>
              )}
              {pipeline && edited && <span className="hint">Save your changes before publishing.</span>}
            </div>
          )}
        </fieldset>
      </form>
      {pipeline?.active_version != null && (
        <Versions token={token} tenantPath={tenantPath} id={pipeline.id} active={pipeline.active_version} />
      )}
    </>
  );
}

function Versions({
  token,
  tenantPath,
  id,
  active,
}: {
  token: string;
  tenantPath: string;
  id: string;
  active: number;
}) {
  const [version, setVersion] = useState(String(active));
  const [published, setPublished] = useState<{ version: number; program: Program } | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  async function load(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy) return;
    setBusy(true);
    setError('');
    setPublished(null);

    try {
      const number = Number(version);
      const program = await adminRequest<Program>(
        token,
        `${tenantPath}/pipelines/${encodeURIComponent(id)}/versions/${number}`,
      );
      setPublished({ version: number, program });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Could not read the published version.');
    } finally {
      setBusy(false);
    }
  }

  return (
    <details className="versions">
      <summary>Published versions</summary>
      <form onSubmit={load} className="version-form">
        <label className="field">
          Version to inspect
          <input
            type="number"
            value={version}
            onChange={(event) => setVersion(event.target.value)}
            min={1}
            max={active}
            required
            disabled={busy}
          />
        </label>
        <ActionButton className="secondary" type="submit" busy={busy} busyLabel="Loading version…">
          Load version
        </ActionButton>
      </form>
      {error && (
        <p className="notice error" role="alert">
          {error}
        </p>
      )}
      {published && (
        <>
          <p className="hint">Version {published.version}</p>
          <pre className="json-preview" aria-label="Published rules">
            {JSON.stringify(published.program, null, 2)}
          </pre>
        </>
      )}
    </details>
  );
}
