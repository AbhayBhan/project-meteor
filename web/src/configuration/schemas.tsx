import { useState } from 'react';
import type { FormEvent } from 'react';
import { ActionButton } from '../action-button';
import { adminRequest, catalogIDPattern, schemaKey } from './api';
import type { SchemaEntry } from './api';

type Props = {
  token: string;
  tenantPath: string;
  schemas: SchemaEntry[];
  onRegister: (entry: SchemaEntry) => void;
  readOnly: boolean;
};

export function Schemas({ token, tenantPath, schemas, onRegister, readOnly }: Props) {
  const [selected, setSelected] = useState(schemas[0] ? schemaKey(schemas[0]) : '');
  const [draft, setDraft] = useState<SchemaEntry | null>(null);
  const [notice, setNotice] = useState('');

  const schema = schemas.find((entry) => schemaKey(entry) === selected);

  return (
    <div className="catalog-grid">
      <section className="panel catalog-list" aria-label="Registered event schemas">
        <div className="catalog-list-heading">
          <h2>Event schemas</h2>
          {!readOnly && (
            <button
              className="secondary compact"
              onClick={() => {
                setDraft({ event_type: '', version: 1, schema: { type: 'object' } });
                setNotice('');
              }}
            >
              New schema
            </button>
          )}
        </div>
        {schemas.length === 0 && <p className="hint">Register a schema before creating a pipeline.</p>}
        {schemas.map((entry) => (
          <button
            className="catalog-item"
            key={schemaKey(entry)}
            aria-pressed={!draft && selected === schemaKey(entry)}
            onClick={() => {
              setSelected(schemaKey(entry));
              setDraft(null);
              setNotice('');
            }}
          >
            <strong>{entry.event_type}</strong>
            <span>Version {entry.version}</span>
          </button>
        ))}
      </section>
      <section className="panel catalog-editor" aria-label="Schema details">
        {notice && (
          <p className="notice" role="status">
            {notice}
          </p>
        )}
        {draft ? (
          <SchemaForm
            key={schemaKey(draft)}
            token={token}
            tenantPath={tenantPath}
            initial={draft}
            onRegister={(entry) => {
              onRegister(entry);
              setSelected(schemaKey(entry));
              setDraft(null);
              setNotice(`Registered ${entry.event_type} version ${entry.version}.`);
            }}
          />
        ) : schema ? (
          <>
            <div className="editor-heading">
              <div>
                <h2>{schema.event_type}</h2>
                <p className="hint">Version {schema.version} · Immutable</p>
              </div>
              {!readOnly && (
                <button
                  className="secondary"
                  onClick={() => {
                    const version = Math.max(
                      ...schemas
                        .filter((entry) => entry.event_type === schema.event_type)
                        .map((entry) => entry.version),
                    );
                    setDraft({ ...schema, version: version + 1 });
                    setNotice('');
                  }}
                >
                  New version
                </button>
              )}
            </div>
            <pre className="json-preview" aria-label="Registered JSON Schema">
              {JSON.stringify(schema.schema, null, 2)}
            </pre>
          </>
        ) : (
          <p className="hint">Choose an event schema or register a new one.</p>
        )}
      </section>
    </div>
  );
}

function SchemaForm({
  token,
  tenantPath,
  initial,
  onRegister,
}: Omit<Props, 'schemas' | 'readOnly'> & { initial: SchemaEntry }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy) return;
    if (busy) return;

    const fields = new FormData(event.currentTarget);
    const eventType = String(fields.get('event_type')).trim();
    const version = Number(fields.get('version'));
    setError('');
    if (
      !catalogIDPattern.test(eventType) ||
      !Number.isInteger(version) ||
      version < 1 ||
      version > 2147483647
    ) {
      setError('Enter a lowercase event type and a positive whole-number version.');
      return;
    }

    let schema: SchemaEntry['schema'];
    try {
      const value: unknown = JSON.parse(String(fields.get('schema')));
      if (
        typeof value !== 'boolean' &&
        (typeof value !== 'object' || value === null || Array.isArray(value))
      ) {
        throw new Error();
      }
      schema = value as SchemaEntry['schema'];
    } catch {
      setError('Enter a valid JSON Schema object or boolean.');
      return;
    }

    setBusy(true);
    try {
      const entry = await adminRequest<SchemaEntry>(token, `${tenantPath}/schemas`, {
        method: 'POST',
        body: { event_type: eventType, version, schema },
      });
      onRegister(entry);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'The schema could not be registered.');
    } finally {
      setBusy(false);
    }
  }

  return (
    <form onSubmit={submit} className="editor-form">
      <h2>Register schema</h2>
      <fieldset className="editor-block" disabled={busy}>
        <div className="fields-row">
          <label className="field">
            Event type
            <input
              name="event_type"
              defaultValue={initial.event_type}
              placeholder="order.created"
              maxLength={64}
              required
            />
          </label>
          <label className="field">
            Schema version
            <input
              name="version"
              type="number"
              defaultValue={initial.version}
              min={1}
              max={2147483647}
              required
            />
          </label>
        </div>
        <label className="field">
          JSON Schema
          <textarea
            name="schema"
            rows={13}
            defaultValue={JSON.stringify(initial.schema, null, 2)}
            spellCheck={false}
            required
          />
        </label>
        <p className="hint">Register a new version when the payload rules change.</p>
        {error && (
          <p className="notice error" role="alert">
            {error}
          </p>
        )}
        <div className="form-actions">
          <ActionButton type="submit" busy={busy} busyLabel="Registering schema…">Register schema</ActionButton>
        </div>
      </fieldset>
    </form>
  );
}
