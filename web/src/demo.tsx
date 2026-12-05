import { useEffect, useRef, useState } from 'react';
import { ActionButton } from './action-button';
import { Icon } from './icon';
import type { IconName } from './icon';

const api = '/api/v1/demo';

type Profile = { events_per_run: number; target_events_per_second: number };
type Receipt = {
  run_id: string;
  state: 'sending' | 'draining' | 'complete' | 'incomplete';
  total: number;
  attempted: number;
  acknowledged: number;
  indexed: number;
  checkpointed: number;
  failed: number;
  started_at: string;
  sending_ended_at?: string;
  settled_at?: string;
};

class DemoRequestError extends Error {
  constructor(message: string, readonly status: number, readonly retryAfter: number) {
    super(message);
  }
}

async function receipt(id: string, method: 'PUT' | 'GET', signal: AbortSignal): Promise<Receipt> {
  const response = await fetch(`${api}/bursts/${id}`, {
    method, cache: 'no-store', redirect: 'error',
    signal: AbortSignal.any([signal, AbortSignal.timeout(5000)]),
  });
  const data = await response.json().catch(() => null);
  if (!response.ok) {
    throw new DemoRequestError(
      data?.message ?? `The demo API returned HTTP ${response.status}.`,
      response.status,
      Number(response.headers.get('Retry-After')) || 0,
    );
  }
  if (data?.run_id !== id || !Number.isInteger(data.total)) {
    throw new Error('The demo API did not return a valid receipt.');
  }
  return data;
}

function finished(result: Receipt | null): boolean {
  return result?.state === 'complete' || result?.state === 'incomplete';
}

function DemoStep({ icon, title, count, total, result }: {
  icon: IconName;
  title: string;
  count: number;
  total: number;
  result: Receipt | null;
}) {
  const state = count === total ? 'done' : finished(result) ? 'failed' : result ? 'active' : 'waiting';
  return (
    <li className="demo-step" data-state={state}>
      <span className="icon-tile"><Icon name={icon} /></span>
      <div>
        <strong>{title}</strong>
        <span>{count.toLocaleString()} of {total.toLocaleString()}</span>
        <progress aria-label={title} value={count} max={total} />
      </div>
    </li>
  );
}

export function Demo() {
  const [profile, setProfile] = useState<Profile | null>(null);
  const [id, setID] = useState('');
  const [result, setResult] = useState<Receipt | null>(null);
  const [action, setAction] = useState<'sending' | 'watching' | null>(null);
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  const [retryUntil, setRetryUntil] = useState(0);
  const request = useRef<AbortController | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    fetch(`${api}/availability`, {
      cache: 'no-store',
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(3000)]),
    }).then(async (response) => {
      if (response.status !== 200) return;
      const profile = await response.json();
      if (!controller.signal.aborted && profile?.events_per_run > 0 && profile.target_events_per_second > 0) {
        setProfile(profile);
      }
    }).catch(() => {});
    return () => {
      controller.abort();
      request.current?.abort();
    };
  }, []);

  useEffect(() => {
    if (!retryUntil) return;
    const timer = window.setTimeout(() => setRetryUntil(0), Math.max(0, retryUntil - Date.now()));
    return () => window.clearTimeout(timer);
  }, [retryUntil]);

  async function run() {
    if (request.current || retryUntil) return;
    if (!crypto.randomUUID) {
      setError('Open the demo over HTTPS or from localhost to send a test event.');
      return;
    }
    const resume = Boolean(id && !finished(result));
    const eventID = resume ? id : crypto.randomUUID();
    const controller = new AbortController();
    request.current = controller;
    setID(eventID);
    setError('');
    setMessage('');

    let current = resume ? result : null;
    if (!current) setResult(null);
    setAction(current ? 'watching' : 'sending');

    try {
      if (!current) {
        current = await receipt(eventID, 'PUT', controller.signal);
        setResult(current);
      }
      setAction('watching');
      const deadline = performance.now() + 55000;
      while (!finished(current) && performance.now() < deadline) {
        await new Promise((resolve) => window.setTimeout(resolve, 1000));
        if (controller.signal.aborted) return;
        current = await receipt(eventID, 'GET', controller.signal);
        setResult(current);
      }
      if (!finished(current)) {
        setMessage('This burst is still in progress. You can check its counts again.');
      }
    } catch (reason) {
      if (controller.signal.aborted) return;
      if (reason instanceof DemoRequestError) {
        if (reason.status === 404) {
          setID('');
          setResult(null);
        }
        if (reason.retryAfter > 0) setRetryUntil(Date.now() + reason.retryAfter * 1000);
      }
      setError(reason instanceof Error ? reason.message : 'The demo request could not be completed.');
    } finally {
      if (!controller.signal.aborted) setAction(null);
      request.current = null;
    }
  }

  if (!profile) return null;

  const total = profile.events_per_run;
  const retryLabel = id ? 'Retry starting burst' : `Run ${total.toLocaleString()}-event burst`;
  const buttonLabel = finished(result) ? 'Run another burst' : result ? 'Check progress' : retryLabel;
  const sendingSeconds = result?.sending_ended_at
    ? (Date.parse(result.sending_ended_at) - Date.parse(result.started_at)) / 1000
    : 0;
  const elapsedSeconds = result?.settled_at
    ? (Date.parse(result.settled_at) - Date.parse(result.started_at)) / 1000
    : 0;

  return (
    <section className="panel demo-panel" aria-labelledby="demo-heading">
      <div className="demo-heading">
        <div>
          <h2 id="demo-heading">Try a live load test</h2>
          <p className="hint">
            Send {total.toLocaleString()} synthetic orders at up to {profile.target_events_per_second.toLocaleString()} events/sec.
          </p>
        </div>
        <ActionButton
          type="button"
          busy={action !== null}
          busyLabel={action === 'sending' ? 'Starting burst…' : 'Watching burst…'}
          disabled={Boolean(retryUntil)}
          onClick={() => void run()}
        >
          <Icon name="worker" /> {buttonLabel}
        </ActionButton>
      </div>
      <ol className="demo-steps" aria-label="Demo burst progress">
        <DemoStep icon="broker" title="Kafka acknowledgments" count={result?.acknowledged ?? 0} total={total} result={result} />
        <DemoStep icon="worker" title="Pipeline outcomes indexed" count={result?.indexed ?? 0} total={total} result={result} />
        <DemoStep icon="aggregation" title="Samples checkpointed" count={result?.checkpointed ?? 0} total={total} result={result} />
      </ol>
      {result && (
        <dl className="demo-receipt">
          <div><dt>Run ID</dt><dd><code>{result.run_id}</code></dd></div>
          {sendingSeconds > 0 && result.acknowledged > 0 && (
            <div><dt>Average Kafka ack rate</dt><dd>{(result.acknowledged / sendingSeconds).toFixed(1)} events/sec</dd></div>
          )}
          {elapsedSeconds > 0 && (
            <div><dt>Observed run time</dt><dd>{elapsedSeconds.toFixed(1)} s</dd></div>
          )}
          {result.failed > 0 && <div><dt>Failed or filtered</dt><dd>{result.failed.toLocaleString()}</dd></div>}
        </dl>
      )}
      {result && (
        <p className={result.state === 'incomplete' ? 'notice error' : 'hint'} role="status">
          {result.state === 'sending' && 'Sending orders to Kafka…'}
          {result.state === 'draining' && 'Waiting for processing and aggregation to catch up…'}
          {result.state === 'complete' && 'Every order was acknowledged, indexed, and checkpointed.'}
          {result.state === 'incomplete' && `Burst incomplete. ${result.attempted.toLocaleString()} of ${total.toLocaleString()} orders were attempted before the run settled.`}
        </p>
      )}
      {message && <p className="hint" role="status">{message}</p>}
      {error && (
        <p className="notice error" role="alert">
          {error}{retryUntil > 0 && ` Retry available at ${new Date(retryUntil).toLocaleTimeString()}.`}
        </p>
      )}
    </section>
  );
}
