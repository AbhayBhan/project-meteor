import { useEffect, useState } from 'react';
import { ActionButton } from './action-button';
import { Demo } from './demo';
import { Icon } from './icon';
import type { IconName } from './icon';

const coreServices = ['api', 'kafka', 'worker', 'postgres'] as const;
const workerBranches = ['delivery', 'aggregation'] as const;
type Service = (typeof coreServices)[number] | (typeof workerBranches)[number];
type ProbeStatus = 'healthy' | 'unavailable';
type Status = ProbeStatus | 'checking' | 'unknown';
type Snapshot = { checked_at: string; services: Partial<Record<Service, ProbeStatus>>; activity?: Activity };

const activityFields = [
  ['accepted_per_second', 'Accepted', 'ingress'],
  ['processed_per_second', 'Processed', 'worker'],
  ['delivered_per_second', 'Delivered', 'delivery'],
  ['failed_per_second', 'Failed', 'failure'],
  ['rejected_per_second', 'Rejected', 'rejected'],
] as const;

type Activity = Partial<Record<(typeof activityFields)[number][0], number | null>> & {
  offset_lag?: Partial<Record<'pipeline' | 'delivery' | 'aggregation', number>>;
};

const labels: Record<Status, string> = {
  healthy: 'Healthy',
  unavailable: 'Unavailable',
  checking: 'Checking',
  unknown: 'Not reported',
};

function isSnapshot(value: unknown): value is Snapshot {
  if (typeof value !== 'object' || value === null || !('checked_at' in value) || !('services' in value)) {
    return false;
  }

  const { checked_at, services } = value;
  if (
    typeof checked_at !== 'string' ||
    !Number.isFinite(Date.parse(checked_at)) ||
    typeof services !== 'object' ||
    services === null
  ) {
    return false;
  }

  const probes = services as Record<string, unknown>;
  return coreServices.every((name) => probes[name] === 'healthy' || probes[name] === 'unavailable');
}

function ServiceStatus({ status }: { status: Status }) {
  return (
    <span className="status" data-status={status}>
      <span className="dot" aria-hidden="true" />
      {labels[status]}
    </span>
  );
}

function ServiceCard({
  title,
  detail,
  icon,
  status,
  lag,
}: {
  title: string;
  detail: string;
  icon: IconName;
  status: Status;
  lag?: number;
}) {
  return (
    <article className="service">
      <div className="service-top">
        <span className="icon-tile"><Icon name={icon} /></span>
        <ServiceStatus status={status} />
      </div>
      <h3>{title}</h3>
      <p>{detail}</p>
      {typeof lag === 'number' && (
        <p className="offset-lag">Offset lag <strong>{lag.toLocaleString()}</strong></p>
      )}
    </article>
  );
}

export function Overview() {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [failed, setFailed] = useState(false);
  const [refresh, setRefresh] = useState(0);
  const [refreshing, setRefreshing] = useState(false);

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
      } finally {
        if (!controller.signal.aborted) setRefreshing(false);
      }
    }

    feed.onmessage = (event) => {
      try {
        receive(JSON.parse(event.data));
      } catch {
        void check();
      }
    };
    feed.onerror = () => {
      void check();
    };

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
  const roleNames = [...coreServices, ...workerBranches.filter((name) => snapshot?.services[name])];
  const healthyCount = roleNames.filter((name) => status(name) === 'healthy').length;

  return (
    <main className="shell overview" id="overview-content" tabIndex={-1}>
      <section className="hero overview-hero" aria-labelledby="overview-heading">
        <div className="hero-content">
          <h1 id="overview-heading">Engine bay</h1>
          <p>Monitor event throughput and follow the pipeline from ingestion to delivery and aggregation.</p>
          <ActionButton className="hero-button" busy={refreshing} busyLabel="Refreshing health…" onClick={() => {
            setRefreshing(true);
            setRefresh((value) => value + 1);
          }}>
            <Icon name="refresh" /> Refresh health
          </ActionButton>
        </div>
        <div className="hero-orbits" aria-hidden="true">
          <span className="orbit orbit-outer" />
          <span className="orbit orbit-middle" />
          <span className="orbit orbit-inner" />
          <span className="orbit-trail" />
          <span className="orbit-point" />
        </div>
      </section>
      <Demo />
      <section className="activity" aria-labelledby="activity-heading">
        <div className="section-heading">
          <h2 id="activity-heading">Event activity</h2>
          <span className="window-label"><Icon name="clock" /> Last 10 seconds</span>
        </div>
        <div className="activity-strip">
          {activityFields.map(([id, label, icon]) => {
            const rate = snapshot?.activity?.[id];
            return (
              <div className="panel metric" key={id}>
                <span className="metric-label">
                  <span className="icon-tile" data-tone={icon}><Icon name={icon} /></span>
                  {label}
                </span>
                <span className="metric-value">
                  {typeof rate === 'number' ? (
                    <>
                      <strong>{rate.toLocaleString(undefined, { maximumFractionDigits: 1 })}</strong>
                      <span>events/s</span>
                    </>
                  ) : (
                    <strong className="metric-missing" aria-label="Rate unavailable">—</strong>
                  )}
                </span>
              </div>
            );
          })}
        </div>
      </section>
      <div className="overview-grid">
        <section className="panel topology" aria-labelledby="event-path">
          <div className="panel-heading">
            <h2 id="event-path">Event topology</h2>
            <span className="badge">Single host</span>
          </div>
          <div className="topology-canvas">
            <div className="path">
              <ServiceCard
                title="Ingestion API"
                detail="Event validation and admission"
                icon="ingress"
                status={status('api')}
              />
              <ServiceCard title="Kafka" detail="Retained streams" icon="broker" status={status('kafka')} />
              <ServiceCard
                title="Pipeline worker"
                detail="Versioned processing and routing"
                icon="worker"
                status={status('worker')}
                lag={snapshot?.activity?.offset_lag?.pipeline}
              />
            </div>
            <div className="branch-services" role="group" aria-label="Output branches">
              <ServiceCard
                title="Delivery"
                detail="HTTPS and Lambda jobs"
                icon="delivery"
                status={status('delivery')}
                lag={snapshot?.activity?.offset_lag?.delivery}
              />
              <ServiceCard
                title="Aggregation"
                detail="Event-time windows and checkpoints"
                icon="aggregation"
                status={status('aggregation')}
                lag={snapshot?.activity?.offset_lag?.aggregation}
              />
            </div>
          </div>
          <p className="panel-footer">Offset lag measures the gap in Kafka offsets and can include transaction markers.</p>
        </section>
        <section className="panel health" aria-labelledby="health-heading">
          <div className="panel-heading">
            <h2 id="health-heading">System health</h2>
            <span className="icon-tile"><Icon name="activity" /></span>
          </div>
          <div className="health-body">
            {snapshot && (
              <div className="health-meter" aria-hidden="true">
                {roleNames.map((name) => <span key={name} data-status={status(name)} />)}
              </div>
            )}
            <p className="health-summary" role="status">
              {failed
                ? 'Health endpoint unreachable'
                : date
                  ? `${healthyCount} of ${roleNames.length} services healthy`
                  : 'Checking service health…'}
            </p>
            <p className="health-time">
              {date && <>Last checked <time dateTime={date.toISOString()}>{date.toLocaleTimeString()}</time></>}
            </p>
          </div>
          <div className="control-plane" role="group" aria-label="Control plane">
            <ServiceCard
              title="PostgreSQL"
              detail="Catalog and durable state"
              icon="database"
              status={status('postgres')}
            />
          </div>
        </section>
      </div>
    </main>
  );
}
