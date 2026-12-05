import { useEffect, useRef, useState } from 'react';
import { ActionButton } from './action-button';
import { Icon } from './icon';
import type { IconName } from './icon';

const api = '/api/v1/demo';
const processingLabels = { processed: 'Outcome indexed', filtered: 'Event filtered', failed: 'Processing failed' };

type Receipt = {
  event_id: string;
  accepted_at: string;
  outcome?: {
    kind: 'processed' | 'filtered' | 'failed';
    error_code?: string;
    pipeline_id?: string;
    pipeline_version?: number;
    source: { topic: string; partition: number; offset: number };
    observed_at: string;
  };
  checkpointed: boolean;
};

class DemoRequestError extends Error {
  constructor(message: string, readonly status: number, readonly retryAfter: number) {
    super(message);
  }
}

async function receipt(id: string, method: 'PUT' | 'GET', signal: AbortSignal): Promise<Receipt> {
  const response = await fetch(`${api}/runs/${id}`, {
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
  if (data?.event_id !== id || typeof data.accepted_at !== 'string') {
    throw new Error('The demo API did not return a valid receipt.');
  }
  return data;
}

function finished(result: Receipt | null): boolean {
  return Boolean(result?.checkpointed || (result?.outcome && result.outcome.kind !== 'processed'));
}

function DemoStep({ icon, title, detail, state }: {
  icon: IconName;
  title: string;
  detail: string;
  state: 'waiting' | 'active' | 'done' | 'failed';
}) {
  return (
    <li className="demo-step" data-state={state}>
      <span className="icon-tile"><Icon name={icon} /></span>
      <div><strong>{title}</strong><span>{detail}</span></div>
    </li>
  );
}

export function Demo() {
  const [enabled, setEnabled] = useState(false);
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
    }).then((response) => {
      if (!controller.signal.aborted) setEnabled(response.status === 204);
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
      const deadline = performance.now() + 25000;
      while (!finished(current) && performance.now() < deadline) {
        await new Promise((resolve) => window.setTimeout(resolve, 1000));
        if (controller.signal.aborted) return;
        current = await receipt(eventID, 'GET', controller.signal);
        setResult(current);
      }
      if (!finished(current)) {
        setMessage('Kafka accepted the event. You can check its progress again.');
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

  if (!enabled) return null;

  const outcome = result?.outcome;
  const processed = outcome?.kind === 'processed';
  const failed = outcome && !processed;
  const source = outcome?.source;
  const processingDetail = outcome ? processingLabels[outcome.kind] : result ? 'Waiting for outcome…' : 'Awaiting admission';
  const aggregationDetail = result?.checkpointed ? 'Sample checkpointed' : processed ? 'Waiting for checkpoint…' : 'Awaiting processing';
  const retryLabel = id ? 'Retry demo run' : 'Send test event';
  const buttonLabel = finished(result) ? 'Send another event' : result ? 'Check progress' : retryLabel;

  return (
    <section className="panel demo-panel" aria-labelledby="demo-heading">
      <div className="demo-heading">
        <div>
          <h2 id="demo-heading">Try a live event</h2>
          <p className="hint">Send a synthetic order through Kafka, pipeline processing, and aggregation.</p>
        </div>
        <ActionButton
          type="button"
          busy={action !== null}
          busyLabel={action === 'sending' ? 'Sending test event…' : 'Watching progress…'}
          disabled={Boolean(retryUntil)}
          onClick={() => void run()}
        >
          <Icon name="worker" /> {buttonLabel}
        </ActionButton>
      </div>
      <ol className="demo-steps" aria-label="Demo event progress" aria-live="polite">
        <DemoStep icon="broker" title="Kafka admission"
          detail={result ? 'Acknowledged' : action === 'sending' ? 'Sending event…' : 'Ready to send'}
          state={result ? 'done' : action === 'sending' ? 'active' : 'waiting'} />
        <DemoStep icon="worker" title="Pipeline processing"
          detail={processingDetail}
          state={processed ? 'done' : failed ? 'failed' : result ? 'active' : 'waiting'} />
        <DemoStep icon="aggregation" title="Aggregation"
          detail={failed ? 'Skipped' : aggregationDetail}
          state={result?.checkpointed ? 'done' : processed ? 'active' : 'waiting'} />
      </ol>
      {result && (
        <dl className="demo-receipt">
          <div><dt>Event ID</dt><dd><code>{result.event_id}</code></dd></div>
          {source && (
            <div><dt>Kafka source</dt><dd><code>{source.topic}</code> · Partition {source.partition} · Offset {source.offset}</dd></div>
          )}
          {outcome?.pipeline_id && (
            <div><dt>Pipeline</dt><dd><code>{outcome.pipeline_id}</code> v{outcome.pipeline_version}</dd></div>
          )}
          {outcome?.error_code && <div><dt>Failure</dt><dd><code>{outcome.error_code}</code></dd></div>}
        </dl>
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
