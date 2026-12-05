import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { ActionButton, LoadingStatus } from '../action-button';
import { adminRequest } from './api';
import type { Pipeline } from './api';

type Offset = { topic: string; partition: number; offset: number };
type Outcome = {
  event_id: string;
  kind: string;
  error_code?: string;
  pipeline_id?: string;
  pipeline_version?: number;
  source: Offset;
  record: Offset;
  observed_at: string;
};
type Delivery = { delivery_id: string; route: string; state: string; attempts: number; error_code?: string };
type History = { outcomes: Outcome[] | null; deliveries: Delivery[] | null };
type Window = {
  pipeline_id: string;
  pipeline_version: number;
  key: string;
  window_seconds: number;
  window_start: string;
  count: number;
  sum?: string;
  min?: string;
  max?: string;
  average?: string;
  final: boolean;
  late_events: number;
};

const stamp = (value: string) => new Date(value).toLocaleString();
const offset = (record: Offset) =>
  `${record.topic} · partition ${record.partition} · offset ${record.offset}`;
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

export function Results({
  token,
  tenantPath,
  pipelines,
  readOnly,
}: {
  token: string;
  tenantPath: string;
  pipelines: Pipeline[];
  readOnly: boolean;
}) {
  const [eventID, setEventID] = useState('');
  const [history, setHistory] = useState<History | null>(null);
  const [inspected, setInspected] = useState('');
  const [replayed, setReplayed] = useState(false);
  const [action, setAction] = useState('');
  const [searchError, setSearchError] = useState('');
  const [readError, setReadError] = useState('');
  const [failures, setFailures] = useState<Outcome[]>([]);
  const [windows, setWindows] = useState<Window[]>([]);
  const [pipeline, setPipeline] = useState('');
  const [refresh, setRefresh] = useState(0);
  const [loadingResults, setLoadingResults] = useState(true);
  const busy = action !== '';

  useEffect(() => {
    const controller = new AbortController();
    setReadError('');
    const options = { signal: controller.signal };

    Promise.all([
      adminRequest<Outcome[] | null>(token, `${tenantPath}/failures`, options),
      adminRequest<Window[] | null>(
        token,
        `${tenantPath}/aggregates?pipeline=${encodeURIComponent(pipeline)}`,
        options,
      ),
    ])
      .then(([recent, aggregates]) => {
        if (!controller.signal.aborted) {
          setFailures(recent ?? []);
          setWindows(aggregates ?? []);
        }
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted)
          setReadError(error instanceof Error ? error.message : 'Could not load operational results.');
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoadingResults(false);
      });

    return () => controller.abort();
  }, [token, tenantPath, pipeline, refresh]);

  async function inspect(id: string, origin = 'search') {
    if (busy) return;
    setSearchError('');
    if (!uuid.test(id.trim())) {
      setSearchError('Enter an event UUID.');
      return;
    }

    setAction(origin);
    setReplayed(false);
    setInspected(id.trim());
    setHistory(null);

    try {
      setHistory(await adminRequest<History>(token, `${tenantPath}/events/${encodeURIComponent(id.trim())}`));
    } catch (error) {
      setSearchError(error instanceof Error ? error.message : 'Could not inspect this event.');
    } finally {
      setAction('');
    }
  }

  async function replay() {
    if (busy || replayed) return;
    setAction('replay');
    setSearchError('');

    try {
      await adminRequest(token, `${tenantPath}/failures/${encodeURIComponent(inspected)}/replay`, {
        method: 'POST',
      });
      setReplayed(true);
    } catch (error) {
      setSearchError(error instanceof Error ? error.message : 'Could not replay this event.');
    } finally {
      setAction('');
    }
  }

  const search = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    void inspect(eventID);
  };

  return (
    <div className="results-stack">
      {readError && (
        <p className="notice error" role="alert">
          {readError}
        </p>
      )}
      <section className="panel catalog-editor" aria-labelledby="event-inspection-title">
        <div className="editor-heading">
          <div>
            <h2 id="event-inspection-title">Event inspection</h2>
            <p className="hint">
              Look up indexed processing outcomes and destination statuses for this tenant.
            </p>
          </div>
        </div>
        <form className="inline-form" onSubmit={search}>
          <label className="field">
            Event ID
            <input
              value={eventID}
              onChange={(event) => setEventID(event.target.value)}
              required
              disabled={busy}
            />
          </label>
          <ActionButton type="submit" disabled={busy} busy={action === 'search'} busyLabel="Looking up event…">
            Look up event
          </ActionButton>
        </form>
        {searchError && (
          <p className="notice error" role="alert">
            {searchError}
          </p>
        )}
        {history && (
          <div className="result-details" aria-live="polite">
            {(history.outcomes?.length ?? 0) === 0 && (history.deliveries?.length ?? 0) === 0 && (
              <p className="hint">No indexed outcomes for this event.</p>
            )}
            {history.outcomes?.map((entry) => (
              <div
                className="result-row"
                key={`${entry.record.topic}:${entry.record.partition}:${entry.record.offset}`}
              >
                <strong>
                  {entry.kind}
                  {entry.pipeline_id ? ` · ${entry.pipeline_id} v${entry.pipeline_version}` : ''}
                </strong>
                {entry.error_code && <code>{entry.error_code}</code>}
                <span className="hint">
                  {stamp(entry.observed_at)} · {offset(entry.source)}
                </span>
              </div>
            ))}
            {history.deliveries?.map((entry) => (
              <div className="result-row" key={entry.delivery_id}>
                <strong>
                  {entry.route} · {entry.state}
                </strong>
                <span className="hint">
                  {entry.attempts} attempts{entry.error_code ? ` · ${entry.error_code}` : ''}
                </span>
              </div>
            ))}
            {!readOnly &&
              history.outcomes?.some(
                (entry) =>
                  entry.kind === 'failed' &&
                  entry.error_code !== 'unbound_legacy_record' &&
                  !entry.error_code?.startsWith('aggregation_'),
              ) && (
                <div className="result-row">
                  <ActionButton
                    className="secondary compact"
                    type="button"
                    disabled={busy || replayed}
                    busy={action === 'replay'}
                    busyLabel="Replaying…"
                    onClick={() => void replay()}
                  >
                    Replay original input
                  </ActionButton>
                  <span className="hint">Uses the original event ID and published pipeline version.</span>
                  {replayed && <span role="status">Kafka acknowledged the replay.</span>}
                </div>
              )}
          </div>
        )}
      </section>
      <section className="panel catalog-editor" aria-labelledby="aggregates-title">
        <div className="editor-heading">
          <div>
            <h2 id="aggregates-title">Aggregate windows</h2>
            <p className="hint">Final windows have passed the event-time watermark.</p>
          </div>
          <ActionButton className="secondary" busy={loadingResults} busyLabel="Refreshing results…" onClick={() => {
            setLoadingResults(true);
            setRefresh((value) => value + 1);
          }}>
            Refresh results
          </ActionButton>
        </div>
        <label className="field result-filter">
          Pipeline
          <select value={pipeline} onChange={(event) => {
            setLoadingResults(true);
            setPipeline(event.target.value);
          }}>
            <option value="">All pipelines</option>
            {pipelines.map(({ id }) => (
              <option key={id}>{id}</option>
            ))}
          </select>
        </label>
        {windows.length > 0 ? (
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>Pipeline</th>
                  <th>Key</th>
                  <th>Window</th>
                  <th>Status</th>
                  <th>Count</th>
                  <th>Sum</th>
                  <th>Min</th>
                  <th>Max</th>
                  <th>Average</th>
                  <th>Late events</th>
                </tr>
              </thead>
              <tbody>
                {windows.map((row) => (
                  <tr
                    key={JSON.stringify([
                      row.pipeline_id,
                      row.pipeline_version,
                      row.key,
                      row.window_start,
                      row.window_seconds,
                    ])}
                  >
                    <td>
                      {row.pipeline_id} v{row.pipeline_version}
                    </td>
                    <td>{row.key}</td>
                    <td>
                      {row.window_seconds / 60} min · {stamp(row.window_start)}
                    </td>
                    <td>{row.final ? 'Final' : 'Open'}</td>
                    <td>{row.count}</td>
                    <td>{row.sum ?? '—'}</td>
                    <td>{row.min ?? '—'}</td>
                    <td>{row.max ?? '—'}</td>
                    <td>{row.average ?? '—'}</td>
                    <td>{row.late_events}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : loadingResults ? (
          <LoadingStatus>Loading aggregate windows…</LoadingStatus>
        ) : (
          <p className="hint">No aggregate windows for this selection.</p>
        )}
      </section>
      <section className="panel catalog-editor" aria-labelledby="failures-title">
        <div className="editor-heading">
          <h2 id="failures-title">Recent failures</h2>
        </div>
        {failures.length === 0 && (loadingResults
          ? <LoadingStatus>Loading recent failures…</LoadingStatus>
          : <p className="hint">No indexed processing failures.</p>)}
        {failures.map((entry) => (
          <div
            className="result-row"
            key={`${entry.record.topic}:${entry.record.partition}:${entry.record.offset}`}
          >
            <strong>{entry.error_code}</strong>
            <span className="hint">
              {stamp(entry.observed_at)} · {offset(entry.source)}
            </span>
            <ActionButton
              className="secondary compact"
              type="button"
              disabled={busy}
              busy={action === entry.event_id}
              busyLabel="Looking up event…"
              onClick={() => {
                setEventID(entry.event_id);
                void inspect(entry.event_id, entry.event_id);
                document.getElementById('event-inspection-title')?.scrollIntoView();
              }}
            >
              Inspect {entry.event_id}
            </ActionButton>
          </div>
        ))}
      </section>
    </div>
  );
}
