import { StrictMode, useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { Configuration } from './configuration';
import './styles.css';

const names = ['api', 'kafka', 'worker', 'postgres'] as const;
const branches = ['delivery', 'aggregation'] as const;
type Service = (typeof names)[number] | (typeof branches)[number];
type ProbeStatus = 'healthy' | 'unavailable';
type Status = ProbeStatus | 'checking' | 'unknown';
type Snapshot = { checked_at: string; services: Partial<Record<Service, ProbeStatus>>; activity?: Activity };

const activityFields = [
  ['accepted_per_second', 'Accepted / s'], ['processed_per_second', 'Processed / s'],
  ['delivered_per_second', 'Delivered / s'], ['failed_per_second', 'Failed / s'], ['rejected_per_second', 'Rejected / s'],
] as const;

type Activity = Partial<Record<(typeof activityFields)[number][0], number | null>> & {
  offset_lag?: Partial<Record<'pipeline' | 'delivery' | 'aggregation', number>>;
};

const labels: Record<Status, string> = {
  healthy: 'Healthy',
  unavailable: 'Unavailable',
  checking: 'Checking',
  unknown: 'Unknown',
};

function isSnapshot(value: unknown): value is Snapshot {
  if (typeof value !== 'object' || value === null || !('checked_at' in value) || !('services' in value)) {
    return false;
  }
  const { checked_at, services } = value;
  if (typeof checked_at !== 'string' || !Number.isFinite(Date.parse(checked_at)) ||
      typeof services !== 'object' || services === null) {
    return false;
  }
  const probes = services as Record<string, unknown>;
  return names.every((name) => probes[name] === 'healthy' || probes[name] === 'unavailable');
}

function ServiceCard({ title, detail, status, lag }: { title: string; detail: string; status: Status; lag?: number }) {
  return (
    <article className="service">
      <h3>{title}</h3>
      <p>{detail}</p>
      {typeof lag === 'number' && <p>Offset lag {lag.toLocaleString()}</p>}
      <span className="status" data-status={status}>
        <span className="dot" aria-hidden="true" />
        {labels[status]}
      </span>
    </article>
  );
}

function Overview() {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [failed, setFailed] = useState(false);
  const [refresh, setRefresh] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    const feed = new EventSource('/api/v1/health/stream');

    function receive(report: unknown) {
      if (!isSnapshot(report)) throw new Error('Invalid health snapshot');
      if (!controller.signal.aborted) {
        setSnapshot(report);
        setFailed(false);
      }
    }

    async function check() {
      try {
        const response = await fetch('/api/v1/health/services', {
          cache: 'no-store',
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(3000)]),
        });
        if (!response.ok) throw new Error('Health request failed');
        receive(await response.json());
      } catch {
        if (!controller.signal.aborted) {
          setSnapshot(null);
          setFailed(true);
        }
      }
    }

    feed.onmessage = (event) => {
      try {
        receive(JSON.parse(event.data));
      } catch {
        void check();
      }
    };
    feed.onerror = () => { void check(); };
    void check();
    return () => {
      controller.abort();
      feed.close();
    };
  }, [refresh]);

  function status(service: Service): Status {
    if (snapshot) return snapshot.services[service] ?? 'unknown';
    if (!failed) return 'checking';
    return service === 'api' ? 'unavailable' : 'unknown';
  }

  const date = snapshot ? new Date(snapshot.checked_at) : null;
  const roleNames = [...names, ...branches.filter((name) => snapshot?.services[name])];
  const healthyCount = roleNames.filter((name) => status(name) === 'healthy').length;

  return (
      <main className="shell">
        <div className="page-heading">
          <div>
            <h1>Engine bay</h1>
            <p>Live health and activity for the local event backbone.</p>
          </div>
          <button onClick={() => setRefresh((value) => value + 1)}>Refresh health</button>
        </div>
        <section className="activity-strip" aria-label="Events per second over the last 10 seconds">
          {activityFields.map(([id, label]) => {
            const rate = snapshot?.activity?.[id];
            return <div key={id}><span>{label}</span><strong>{typeof rate === 'number' ? rate.toLocaleString(undefined, { maximumFractionDigits: 1 }) : '—'}</strong></div>;
          })}
        </section>
        <section className="panel" aria-labelledby="event-path">
          <div className="panel-heading">
            <h2 id="event-path">Event path</h2>
            <span>Single host</span>
          </div>
          <div className="path">
            <ServiceCard title="Ingestion API" detail="Validates and publishes events" status={status('api')} />
            <ServiceCard title="Kafka" detail="Input topic and partition leaders" status={status('kafka')} />
            <ServiceCard title="Pipeline worker" detail="Runs pipelines on assigned partitions" status={status('worker')} lag={snapshot?.activity?.offset_lag?.pipeline} />
          </div>
          {(snapshot?.services.delivery || snapshot?.services.aggregation) && <div className="storage" aria-labelledby="outputs-heading">
            <h2 id="outputs-heading">Output branches</h2>
            <div className="branch-services">
              {snapshot.services.delivery && <ServiceCard title="Delivery" detail="HTTPS and Lambda jobs" status={status('delivery')} lag={snapshot.activity?.offset_lag?.delivery} />}
              {snapshot.services.aggregation && <ServiceCard title="Aggregation" detail="Event-time windows and checkpoints" status={status('aggregation')} lag={snapshot.activity?.offset_lag?.aggregation} />}
            </div>
          </div>}
          <div className="storage" aria-labelledby="storage-heading">
            <h2 id="storage-heading">Control plane</h2>
            <ServiceCard title="PostgreSQL" detail="Database connectivity" status={status('postgres')} />
          </div>
          <footer className="panel-footer">
            <span role="status">{failed ? 'Health endpoint unreachable' : date ? `${healthyCount} of ${roleNames.length} services healthy` : 'Checking service health'}</span>
            {date && <span>Last checked <time dateTime={date.toISOString()}>{date.toLocaleTimeString()}</time></span>}
          </footer>
        </section>
      </main>
  );
}

function App() {
  const [configuring, setConfiguring] = useState(() => window.location.hash === '#configuration');

  useEffect(() => {
    function navigate() {
      setConfiguring(window.location.hash === '#configuration');
    }
    window.addEventListener('hashchange', navigate);
    return () => window.removeEventListener('hashchange', navigate);
  }, []);

  return (
    <>
      <header className="masthead">
        <div className="shell masthead-inner">
          <a className="brand" href="#overview"><span aria-hidden="true" className="brand-mark" />Project Meteor</a>
          <nav className="primary-nav" aria-label="Main navigation">
            <a href="#overview" aria-current={configuring ? undefined : 'page'}>Overview</a>
            <a href="#configuration" aria-current={configuring ? 'page' : undefined}>Configuration</a>
          </nav>
          <span className="environment">Local environment</span>
        </div>
      </header>
      {!configuring && <Overview />}
      <div hidden={!configuring}><Configuration /></div>
    </>
  );
}

createRoot(document.getElementById('root')!).render(<StrictMode><App /></StrictMode>);
