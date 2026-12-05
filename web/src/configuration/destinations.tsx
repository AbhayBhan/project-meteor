import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { ActionButton, LoadingStatus } from '../action-button';
import { adminRequest, catalogIDPattern } from './api';

type Settings = {
  kind: 'https' | 'lambda';
  disabled?: boolean;
  url?: string;
  method?: 'POST' | 'PUT';
  signing_key_env?: string;
  function_arn?: string;
  invocation_mode?: 'Event' | 'RequestResponse';
  timeout_seconds: number;
  max_attempts: number;
};

type Destination = { route: string; revision: number; configured_at: string; settings: Settings };

export function Destinations({
  token,
  tenantPath,
  readOnly,
}: {
  token: string;
  tenantPath: string;
  readOnly: boolean;
}) {
  const [entries, setEntries] = useState<Destination[] | null>(null);
  const [selected, setSelected] = useState('');
  const [error, setError] = useState('');
  const [notice, setNotice] = useState('');

  const active = entries?.find((entry) => entry.route === selected);

  useEffect(() => {
    const controller = new AbortController();
    adminRequest<Destination[] | null>(token, `${tenantPath}/destinations`, { signal: controller.signal })
      .then((data) => {
        if (controller.signal.aborted) return;
        setEntries(data ?? []);
        setSelected(data?.[0]?.route ?? '');
      })
      .catch((reason: unknown) => {
        if (!controller.signal.aborted)
          setError(reason instanceof Error ? reason.message : 'Destinations could not be loaded.');
      });

    return () => controller.abort();
  }, [tenantPath, token]);

  if (error)
    return (
      <p role="alert" className="notice error">
        {error}
      </p>
    );
  if (!entries) return <LoadingStatus>Loading destinations…</LoadingStatus>;

  return (
    <div className="catalog-grid">
      <section className="panel catalog-list" aria-label="Delivery destinations">
        <div className="catalog-list-heading">
          <h2>Destinations</h2>
          {!readOnly && (
            <button
              className="secondary compact"
              onClick={() => {
                setSelected('');
                setNotice('');
              }}
            >
              New destination
            </button>
          )}
        </div>
        {entries.length === 0 && (
          <p className="hint">Match a destination’s route name to a published pipeline route.</p>
        )}
        {entries.map((entry) => (
          <button
            key={entry.route}
            className="catalog-item"
            aria-pressed={selected === entry.route}
            onClick={() => {
              setSelected(entry.route);
              setNotice('');
            }}
          >
            <strong>{entry.route}</strong>
            <span>
              {entry.settings.kind === 'https' ? 'HTTPS' : 'AWS Lambda'} ·{' '}
              {entry.settings.disabled ? 'Disabled' : 'Enabled'}
            </span>
          </button>
        ))}
      </section>
      <section className="panel catalog-editor" aria-label="Destination details">
        {notice && (
          <p className="notice" role="status">
            {notice}
          </p>
        )}
        {(active || !readOnly) && (
          <DestinationForm
            key={selected}
            token={token}
            tenantPath={tenantPath}
            active={active}
            readOnly={readOnly}
            onSave={(entry) => {
              setEntries((current) =>
                [...(current ?? []).filter(({ route }) => route !== entry.route), entry].sort((a, b) =>
                  a.route.localeCompare(b.route),
                ),
              );
              setSelected((route) => (route === '' ? entry.route : route));
              setNotice(`Saved ${entry.route} revision ${entry.revision}.`);
            }}
          />
        )}
      </section>
    </div>
  );
}

function DestinationForm({
  token,
  tenantPath,
  active,
  onSave,
  readOnly,
}: {
  token: string;
  tenantPath: string;
  active?: Destination;
  onSave: (entry: Destination) => void;
  readOnly: boolean;
}) {
  const [kind, setKind] = useState<Settings['kind']>(active?.settings.kind ?? 'https');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy || readOnly) return;
    const data = new FormData(event.currentTarget);
    const get = (key: string) => String(data.get(key) ?? '').trim();
    const route = get('route');
    if (!catalogIDPattern.test(route)) {
      setError('Enter a valid lowercase route name.');
      return;
    }

    const settings: Settings = {
      kind,
      disabled: data.has('disabled'),
      timeout_seconds: Number(get('timeout')),
      max_attempts: Number(get('attempts')),
    };
    if (kind === 'https') {
      settings.url = get('url');
      settings.method = get('method') === 'PUT' ? 'PUT' : 'POST';
      settings.signing_key_env = get('signing_key_env') || undefined;
    } else {
      settings.function_arn = get('function');
      settings.invocation_mode = get('mode') === 'RequestResponse' ? 'RequestResponse' : 'Event';
    }

    setBusy(true);
    setError('');

    try {
      onSave(
        await adminRequest<Destination>(token, `${tenantPath}/destinations/${encodeURIComponent(route)}`, {
          method: 'PUT',
          body: settings,
        }),
      );
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'The destination could not be saved.');
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="editor-form" onSubmit={save}>
      <h2>{active?.route ?? 'New destination'}</h2>
      {active && <p className="hint">Revision {active.revision}</p>}
      <fieldset className="editor-block" disabled={busy || readOnly}>
        <div className="fields-row">
          <label className="field">
            Route name
            <input
              name="route"
              defaultValue={active?.route}
              placeholder="archive"
              maxLength={64}
              required
              readOnly={Boolean(active)}
            />
          </label>
          <label className="field">
            Connector
            <select
              value={kind}
              onChange={(event) => setKind(event.target.value === 'lambda' ? 'lambda' : 'https')}
            >
              <option value="https">HTTPS</option>
              <option value="lambda">AWS Lambda</option>
            </select>
          </label>
        </div>
        {kind === 'https' ? (
          <>
            <label className="field">
              Endpoint URL
              <input
                name="url"
                type="url"
                defaultValue={active?.settings.url}
                placeholder="https://receiver.example/events"
                required
              />
            </label>
            <div className="fields-row">
              <label className="field">
                HTTP method
                <select name="method" defaultValue={active?.settings.method ?? 'POST'}>
                  <option>POST</option>
                  <option>PUT</option>
                </select>
              </label>
              <label className="field">
                Signing key environment variable
                <input
                  name="signing_key_env"
                  defaultValue={active?.settings.signing_key_env}
                  placeholder="METEOR_DESTINATION_SECRET_ARCHIVE"
                />
              </label>
            </div>
            <p className="hint">
              The host must be listed in <code>METEOR_DELIVERY_HTTP_HOSTS</code>.
            </p>
          </>
        ) : (
          <>
            <label className="field">
              Function ARN
              <input
                name="function"
                defaultValue={active?.settings.function_arn}
                placeholder="arn:aws:lambda:region:account:function:name"
                required
              />
            </label>
            <label className="field">
              Invocation mode
              <select name="mode" defaultValue={active?.settings.invocation_mode ?? 'Event'}>
                <option value="Event">Asynchronous</option>
                <option value="RequestResponse">Synchronous</option>
              </select>
            </label>
            <p className="hint">
              Lambda invocation requires <code>METEOR_DELIVERY_ENABLE_LAMBDA</code> and an AWS credential
              provider.
            </p>
          </>
        )}
        <div className="fields-row">
          <label className="field">
            Timeout in seconds
            <input
              name="timeout"
              type="number"
              min={1}
              max={10}
              defaultValue={active?.settings.timeout_seconds ?? 5}
              required
            />
          </label>
          <label className="field">
            Maximum attempts
            <input
              name="attempts"
              type="number"
              min={1}
              max={10}
              defaultValue={active?.settings.max_attempts ?? 5}
              required
            />
          </label>
        </div>
        <label className="toggle">
          <input name="disabled" type="checkbox" defaultChecked={active?.settings.disabled} />
          Disable new deliveries to this route
        </label>
        {error && (
          <p className="notice error" role="alert">
            {error}
          </p>
        )}
        {!readOnly && (
          <div className="form-actions">
            <ActionButton type="submit" busy={busy} busyLabel="Saving destination…">Save destination</ActionButton>
          </div>
        )}
      </fieldset>
    </form>
  );
}
