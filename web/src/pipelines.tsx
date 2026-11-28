import { useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { adminRequest, catalogID, schemaKey } from './catalog-api';
import type { Draft, Pipeline, Program, SchemaEntry } from './catalog-api';

type Props = {
  token: string;
  path: string;
  pipelines: Pipeline[];
  schemas: SchemaEntry[];
  onUpdate: (pipeline: Pipeline) => void;
  readOnly: boolean;
};

export function Pipelines({ token, path, pipelines, schemas, onUpdate, readOnly }: Props) {
  const [selected, setSelected] = useState(pipelines[0]?.id ?? '');
  const [notice, setNotice] = useState('');
  const pipeline = pipelines.find(({ id }) => id === selected);

  function select(id: string) {
    setSelected(id);
    setNotice('');
  }

  return (
    <div className="catalog-grid">
      <section className="panel catalog-list" aria-label="Pipelines">
        <div className="catalog-list-heading">
          <h2>Pipelines</h2>
          {!readOnly && <button className="secondary compact" aria-pressed={!selected} onClick={() => select('')}>New pipeline</button>}
        </div>
        {pipelines.length === 0 && <p className="hint">No pipeline drafts yet.</p>}
        {pipelines.map((entry) => (
          <button className="catalog-item" key={entry.id} aria-pressed={selected === entry.id} onClick={() => select(entry.id)}>
            <strong>{entry.id}</strong>
            <span>{entry.active_version ? `${entry.paused ? 'Paused' : 'Active'} · v${entry.active_version}` : 'Draft'}</span>
          </button>
        ))}
      </section>
      <section className="panel catalog-editor" aria-label="Pipeline details">
        {notice && <p className="notice" role="status">{notice}</p>}
        {(pipeline || !readOnly) && <PipelineForm key={selected} token={token} path={path} pipeline={pipeline} schemas={schemas} readOnly={readOnly}
          existingIDs={pipelines.map(({ id }) => id)} onChange={(entry, message) => {
            onUpdate(entry);
            setSelected((current) => current === '' && !pipeline ? entry.id : current);
            setNotice(message);
          }} clearNotice={() => setNotice('')} />}
      </section>
    </div>
  );
}

type Mapping = { id: number; output: string; input: string };

type Form = {
  id: string;
  schema: string;
  filterEnabled: boolean;
  filterField: string;
  filterValue: string;
  mappings: Mapping[];
  routes: string;
  aggregateEnabled: boolean;
  aggregateKey: string;
  aggregateValue: string;
  lateness: string;
};

function initialForm(pipeline: Pipeline | undefined): Form {
  return {
    id: pipeline?.id ?? '',
    schema: pipeline ? schemaKey({ event_type: pipeline.event_type, version: pipeline.schema_version }) : '',
    filterEnabled: Boolean(pipeline?.program.filter),
    filterField: pipeline?.program.filter?.field ?? '',
    filterValue: pipeline?.program.filter?.equals ?? '',
    mappings: Object.entries(pipeline?.program.map ?? {}).map(([output, input], id) => ({ id, output, input })),
    routes: pipeline?.program.routes?.join(', ') ?? '',
    aggregateEnabled: Boolean(pipeline?.program.aggregate),
    aggregateKey: pipeline?.program.aggregate?.key_field ?? '',
    aggregateValue: pipeline?.program.aggregate?.value_field ?? '',
    lateness: String(pipeline?.program.aggregate?.lateness_seconds ?? 30),
  };
}

function toProgram(form: Form): Program {
  const routes = form.routes.split(',').map((route) => route.trim()).filter(Boolean);
  if ((!form.aggregateEnabled && routes.length < 1) || routes.length > 16 || new Set(routes).size !== routes.length || routes.some((route) => !catalogID.test(route))) {
    throw new Error('Enter up to 16 unique lowercase routes and supply at least one route or an aggregation.');
  }
  const mappings = form.mappings.map(({ output, input }) => [output.trim(), input.trim()] as const);
  if (mappings.some(([output, input]) => !catalogID.test(output) || !catalogID.test(input)) ||
      new Set(mappings.map(([output]) => output)).size !== mappings.length) {
    throw new Error('Each mapping needs a valid input field and a unique output field.');
  }
  const program: Program = { routes };
  if (form.filterEnabled) {
    if (!catalogID.test(form.filterField.trim()) || new TextEncoder().encode(form.filterValue).length > 1024) {
      throw new Error('Enter a valid filter field and an equality value of at most 1024 bytes.');
    }
    program.filter = { field: form.filterField.trim(), equals: form.filterValue };
  }
  if (mappings.length > 0) program.map = Object.fromEntries(mappings);
  if (form.aggregateEnabled) {
    const key = form.aggregateKey.trim();
    const value = form.aggregateValue.trim();
    const lateness = Number(form.lateness);
    if (!catalogID.test(key) || (value && !catalogID.test(value)) || !Number.isInteger(lateness) || lateness < 0 || lateness > 3600) {
      throw new Error('Enter a grouping field, an optional numeric field, and lateness between 0 and 3600 seconds.');
    }
    program.aggregate = { key_field: key, value_field: value || undefined, lateness_seconds: lateness };
  }
  return program;
}

type EditorProps = {
  token: string;
  path: string;
  pipeline?: Pipeline;
  schemas: SchemaEntry[];
  existingIDs: string[];
  onChange: (pipeline: Pipeline, message: string) => void;
  clearNotice: () => void;
  readOnly: boolean;
};

function PipelineForm({ token, path, pipeline, schemas, existingIDs, onChange, clearNotice, readOnly }: EditorProps) {
  const [form, setForm] = useState(() => initialForm(pipeline));
  const [saved, setSaved] = useState(() => initialForm(pipeline));
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  const nextMapping = useRef(form.mappings.length);
  const edited = JSON.stringify(form) !== JSON.stringify(saved);

  function update<K extends keyof Form>(field: K, value: Form[K]) {
    setForm((current) => ({ ...current, [field]: value }));
    clearNotice();
  }

  function updateMapping(id: number, field: 'input' | 'output', value: string) {
    update('mappings', form.mappings.map((entry) => entry.id === id ? { ...entry, [field]: value } : entry));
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
      if (!catalogID.test(id)) throw new Error('Enter a lowercase pipeline ID of up to 64 characters.');
      if (!pipeline && existingIDs.includes(id)) throw new Error('A pipeline with that ID already exists. Select it to edit its draft.');
      const schema = schemas.find((entry) => schemaKey(entry) === form.schema);
      const binding = pipeline ?? (schema && { event_type: schema.event_type, schema_version: schema.version });
      if (!binding) throw new Error('Choose a registered event schema.');
      const draft: Draft = {
        event_type: binding.event_type,
        schema_version: binding.schema_version,
        program: toProgram(form),
      };
      await adminRequest(token, `${path}/pipelines/${encodeURIComponent(id)}`, { method: 'PUT', body: draft });
      setSaved(form);
      onChange({ id, ...draft, active_version: pipeline?.active_version ?? null, paused: pipeline?.paused ?? false }, `Saved draft for ${id}.`);
    });
  }

  function control(operation: 'publish' | 'pause' | 'resume') {
    if (!pipeline || (operation === 'publish' && edited)) return;
    void run(operation, async () => {
      const endpoint = `${path}/pipelines/${encodeURIComponent(pipeline.id)}/${operation}`;
      if (operation === 'publish') {
        const { version } = await adminRequest<{ version: number }>(token, endpoint, { method: 'POST' });
        onChange({ ...pipeline, active_version: version }, `Published version ${version} of ${pipeline.id}.`);
        return;
      }
      await adminRequest(token, endpoint, { method: 'POST' });
      onChange({ ...pipeline, paused: operation === 'pause' }, operation === 'pause'
        ? `Paused ${pipeline.id}. New events for this pipeline will be rejected until it resumes.`
        : `Resumed ${pipeline.id}.`);
    });
  }

  return (
    <>
      <div className="editor-heading">
        <div>
          <h2>{pipeline?.id ?? 'New pipeline'}</h2>
          <p className="hint">{pipeline?.active_version ? `${pipeline.paused ? 'Paused' : 'Active'} · Version ${pipeline.active_version}` : 'Pipeline draft'}</p>
        </div>
        {!readOnly && pipeline?.active_version != null && <button className="secondary" type="button" disabled={Boolean(busy)}
          onClick={() => control(pipeline.paused ? 'resume' : 'pause')}>
          {busy === 'pause' || busy === 'resume' ? 'Updating…' : pipeline.paused ? 'Resume pipeline' : 'Pause pipeline'}
        </button>}
      </div>
      <form onSubmit={save} className="editor-form">
        <fieldset className="editor-block" disabled={Boolean(busy) || readOnly}>
          <div className="fields-row">
            <label className="field">Pipeline ID<input value={form.id} onChange={(event) => update('id', event.target.value)} maxLength={64} required readOnly={Boolean(pipeline)} placeholder="order-archive" /></label>
            {pipeline ? <label className="field">Event schema<input value={`${pipeline.event_type} · v${pipeline.schema_version}`} readOnly /></label> : (
              <label className="field">Event schema<select value={form.schema} onChange={(event) => update('schema', event.target.value)} required>
                <option value="">Choose a schema</option>
                {schemas.map((schema) => <option key={schemaKey(schema)} value={schemaKey(schema)}>{schema.event_type} · v{schema.version}</option>)}
              </select></label>
            )}
          </div>
          {!pipeline && schemas.length === 0 && <p className="hint">Register an event schema first.</p>}
          <section className="operation" aria-labelledby="filter-title">
            <div className="operation-heading">
              <h3 id="filter-title">Filter</h3>
              <label className="toggle"><input type="checkbox" checked={form.filterEnabled} onChange={(event) => update('filterEnabled', event.target.checked)} />Enable filter</label>
            </div>
            {form.filterEnabled && (
              <div className="fields-row">
                <label className="field">Filter field<input value={form.filterField} onChange={(event) => update('filterField', event.target.value)} placeholder="status" required /></label>
                <label className="field">Equals<input value={form.filterValue} onChange={(event) => update('filterValue', event.target.value)} placeholder="confirmed" /></label>
              </div>
            )}
          </section>
          <section className="operation" aria-labelledby="mapping-title">
            <div className="operation-heading">
              <h3 id="mapping-title">Field mapping</h3>
              <button className="secondary compact" type="button" disabled={form.mappings.length >= 32}
                onClick={() => update('mappings', [...form.mappings, { id: nextMapping.current++, input: '', output: '' }])}>Add mapping</button>
            </div>
            {form.mappings.length === 0 && <p className="hint">The pipeline keeps the incoming payload fields.</p>}
            {form.mappings.map((mapping) => (
              <div className="mapping-row" key={mapping.id}>
                <label className="field">Input field<input value={mapping.input} onChange={(event) => updateMapping(mapping.id, 'input', event.target.value)} required /></label>
                <label className="field">Output field<input value={mapping.output} onChange={(event) => updateMapping(mapping.id, 'output', event.target.value)} required /></label>
                <button className="secondary compact" type="button" aria-label={`Remove mapping ${mapping.output || mapping.id + 1}`}
                  onClick={() => update('mappings', form.mappings.filter(({ id }) => id !== mapping.id))}>Remove</button>
              </div>
            ))}
          </section>
          <section className="operation">
            <label className="field">Routes<input value={form.routes} onChange={(event) => update('routes', event.target.value)} placeholder="archive, notifications" required={!form.aggregateEnabled} /></label>
            <p className="hint">Separate logical route names with commas.</p>
          </section>
          <section className="operation" aria-labelledby="aggregate-title">
            <div className="operation-heading">
              <h3 id="aggregate-title">Aggregation</h3>
              <label className="toggle"><input type="checkbox" checked={form.aggregateEnabled} onChange={(event) => update('aggregateEnabled', event.target.checked)} />Enable aggregation</label>
            </div>
            {form.aggregateEnabled && <>
              <div className="fields-row">
                <label className="field">Grouping field<input value={form.aggregateKey} onChange={(event) => update('aggregateKey', event.target.value)} placeholder="currency" required /></label>
                <label className="field">Numeric field<input value={form.aggregateValue} onChange={(event) => update('aggregateValue', event.target.value)} placeholder="Optional for counts" /></label>
              </div>
              <div className="fields-row">
                <label className="field">Allowed lateness in seconds<input type="number" min={0} max={3600} value={form.lateness} onChange={(event) => update('lateness', event.target.value)} required /></label>
              </div>
              <p className="hint">Uses transformed fields and 1-minute, 5-minute and 1-hour windows.</p>
            </>}
          </section>
          {error && <p className="notice error" role="alert">{error}</p>}
          {!readOnly && <div className="form-actions">
            <button type="submit" disabled={Boolean(pipeline) && !edited}>{busy === 'save' ? 'Saving…' : 'Save draft'}</button>
            {pipeline && <button className="secondary" type="button" disabled={edited} onClick={() => control('publish')}>{busy === 'publish' ? 'Publishing…' : 'Publish version'}</button>}
            {pipeline && edited && <span className="hint">Save your changes before publishing.</span>}
          </div>}
        </fieldset>
      </form>
      {pipeline?.active_version != null && <Versions token={token} path={path} id={pipeline.id} active={pipeline.active_version} />}
    </>
  );
}

function Versions({ token, path, id, active }: { token: string; path: string; id: string; active: number }) {
  const [version, setVersion] = useState(String(active));
  const [published, setPublished] = useState<{ version: number; program: Program } | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  async function load(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusy(true);
    setError('');
    setPublished(null);
    try {
      const number = Number(version);
      const program = await adminRequest<Program>(token, `${path}/pipelines/${encodeURIComponent(id)}/versions/${number}`);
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
        <label className="field">Version to inspect<input type="number" value={version} onChange={(event) => setVersion(event.target.value)} min={1} max={active} required disabled={busy} /></label>
        <button className="secondary" type="submit" disabled={busy}>{busy ? 'Loading…' : 'Load version'}</button>
      </form>
      {error && <p className="notice error" role="alert">{error}</p>}
      {published && <><p className="hint">Version {published.version}</p><pre className="json-preview" aria-label="Published rules">{JSON.stringify(published.program, null, 2)}</pre></>}
    </details>
  );
}
