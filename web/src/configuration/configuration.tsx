import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { ActionButton, LoadingStatus } from '../action-button';
import { Icon } from '../icon';
import { adminRequest } from './api';
import type { Pipeline, SchemaEntry } from './api';
import { Pipelines } from './pipelines';
import { Schemas } from './schemas';
import { Destinations } from './destinations';
import { Results } from './results';

type Access = { token: string; tenants: string[]; readOnly: boolean };
type Catalog = { pipelines: Pipeline[]; schemas: SchemaEntry[] };

export function Configuration() {
  const [access, setAccess] = useState<Access | null>(null);
  const [tenant, setTenant] = useState('');
  const [authError, setAuthError] = useState('');
  const [unlocking, setUnlocking] = useState(false);

  async function unlock(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const token = String(new FormData(event.currentTarget).get('token') ?? '').trim();
    if (!token || unlocking) return;

    setAuthError('');
    setUnlocking(true);

    try {
      const [available, access] = await Promise.all([
        adminRequest<string[] | null>(token, '/tenants'),
        adminRequest<{ role: string }>(token, '/access'),
      ]);

      const tenants = available ?? [];
      setTenant(tenants[0] ?? '');
      setAccess({ token, tenants, readOnly: access.role === 'viewer' });
    } catch (error) {
      setAuthError(error instanceof Error ? error.message : 'Configuration could not be unlocked.');
    } finally {
      setUnlocking(false);
    }
  }

  return (
    <main className="shell configuration" id="configuration-content" tabIndex={-1}>
      <section className="hero config-hero" aria-labelledby="config-heading">
        <div className="hero-content">
          <h1 id="config-heading">Configuration</h1>
          <p>Manage schemas, pipelines, and destinations. Inspect processing and aggregation results.</p>
        </div>
        {access && (
          <button
            className="hero-button"
            onClick={() => {
              setAccess(null);
              setTenant('');
            }}
          >
            <Icon name="lock" /> Lock configuration
          </button>
        )}
      </section>
      {access ? (
        access.tenants.length > 0 ? (
          <>
            <div className="panel tenant-toolbar">
              <label className="field tenant-picker">
                Tenant
                <select value={tenant} onChange={(event) => setTenant(event.target.value)}>
                  {access.tenants.map((name) => (
                    <option key={name}>{name}</option>
                  ))}
                </select>
              </label>
              <span className="badge">
                <Icon name="lock" /> {access.readOnly ? 'Read-only access' : 'Administrator'}
              </span>
            </div>
            <TenantCatalog key={tenant} tenant={tenant} token={access.token} readOnly={access.readOnly} />
          </>
        ) : (
          <p role="status">The catalog has no tenants.</p>
        )
      ) : (
        <section className="panel unlock-panel" aria-labelledby="access-heading">
          <span className="icon-tile unlock-icon"><Icon name="lock" /></span>
          <h2 id="access-heading">Configuration access</h2>
          <p className="hint">
            Use <code>METEOR_ADMIN_TOKEN</code> from Project Meteor’s local <code>.env</code> file, or a
            configured viewer token for read-only access.
          </p>
          <form onSubmit={unlock}>
            <label className="field">
              Configuration token
              <input name="token" type="password" autoComplete="off" required disabled={unlocking} />
            </label>
            {authError && (
              <p className="notice error" role="alert">
                {authError}
              </p>
            )}
            <ActionButton type="submit" busy={unlocking} busyLabel="Checking access…">
              Unlock configuration
            </ActionButton>
          </form>
        </section>
      )}
    </main>
  );
}

function TenantCatalog({ tenant, token, readOnly }: { tenant: string; token: string; readOnly: boolean }) {
  const [catalog, setCatalog] = useState<Catalog | null>(null);
  const [section, setSection] = useState<'pipelines' | 'schemas' | 'destinations' | 'results'>('pipelines');
  const [error, setError] = useState('');
  const [retry, setRetry] = useState(0);
  const [retrying, setRetrying] = useState(false);

  const tenantPath = `/tenants/${encodeURIComponent(tenant)}`;

  useEffect(() => {
    const controller = new AbortController();
    const options = { signal: controller.signal };

    Promise.all([
      adminRequest<Pipeline[] | null>(token, `${tenantPath}/pipelines`, options),
      adminRequest<SchemaEntry[] | null>(token, `${tenantPath}/schemas`, options),
    ])
      .then(([pipelines, schemas]) => {
        if (!controller.signal.aborted) {
          setError('');
          setCatalog({ pipelines: pipelines ?? [], schemas: schemas ?? [] });
        }
      })
      .catch((reason: unknown) => {
        if (!controller.signal.aborted)
          setError(reason instanceof Error ? reason.message : 'The catalog could not be loaded.');
      })
      .finally(() => {
        if (!controller.signal.aborted) setRetrying(false);
      });

    return () => controller.abort();
  }, [tenantPath, token, retry]);

  if (error)
    return (
      <div className="notice error retry-notice">
        <p role="alert">{error}</p>
        <ActionButton className="secondary" busy={retrying} busyLabel="Retrying…" onClick={() => {
          setRetrying(true);
          setRetry((value) => value + 1);
        }}>
          Retry
        </ActionButton>
      </div>
    );
  if (!catalog) return <LoadingStatus>Loading tenant configuration…</LoadingStatus>;

  function updatePipeline(value: Pipeline) {
    setCatalog(
      (current) =>
        current && {
          ...current,
          pipelines: [...current.pipelines.filter((pipeline) => pipeline.id !== value.id), value].sort(
            (left, right) => left.id.localeCompare(right.id),
          ),
        },
    );
  }

  return (
    <>
      <div className="section-nav" aria-label="Configuration section" role="group">
        <button type="button" aria-pressed={section === 'pipelines'} onClick={() => setSection('pipelines')}>
          <Icon name="worker" /> Pipelines
        </button>
        <button type="button" aria-pressed={section === 'schemas'} onClick={() => setSection('schemas')}>
          <Icon name="schema" /> Event schemas
        </button>
        <button
          type="button"
          aria-pressed={section === 'destinations'}
          onClick={() => setSection('destinations')}
        >
          <Icon name="delivery" /> Destinations
        </button>
        <button type="button" aria-pressed={section === 'results'} onClick={() => setSection('results')}>
          <Icon name="activity" /> Results
        </button>
      </div>
      <div hidden={section !== 'pipelines'}>
        <Pipelines
          token={token}
          tenantPath={tenantPath}
          pipelines={catalog.pipelines}
          schemas={catalog.schemas}
          onUpdate={updatePipeline}
          readOnly={readOnly}
        />
      </div>
      <div hidden={section !== 'schemas'}>
        <Schemas
          token={token}
          tenantPath={tenantPath}
          schemas={catalog.schemas}
          readOnly={readOnly}
          onRegister={(schema) => {
            setCatalog(
              (current) =>
                current && {
                  ...current,
                  schemas: [...current.schemas, schema].sort(
                    (left, right) =>
                      left.event_type.localeCompare(right.event_type) || left.version - right.version,
                  ),
                },
            );
          }}
        />
      </div>
      {section === 'destinations' && (
        <Destinations token={token} tenantPath={tenantPath} readOnly={readOnly} />
      )}
      {section === 'results' && (
        <Results token={token} tenantPath={tenantPath} pipelines={catalog.pipelines} readOnly={readOnly} />
      )}
    </>
  );
}
