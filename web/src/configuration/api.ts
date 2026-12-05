export type SchemaEntry = {
  event_type: string;
  version: number;
  schema: Record<string, unknown> | boolean;
};

export type Program = {
  filter?: { field: string; equals: string };
  map?: Record<string, string>;
  routes: string[];
  aggregate?: { key_field: string; value_field?: string; lateness_seconds: number };
};

export type Draft = { event_type: string; schema_version: number; program: Program };
export type Pipeline = Draft & { id: string; active_version: number | null; paused: boolean };

type RequestOptions = { method?: 'PUT' | 'POST'; body?: unknown; signal?: AbortSignal };

export async function adminRequest<T>(token: string, path: string, options: RequestOptions = {}): Promise<T> {
  const headers = new Headers({ Authorization: `Bearer ${token}` });
  if (options.body !== undefined) headers.set('Content-Type', 'application/json');

  const timeout = AbortSignal.timeout(6500);
  const response = await fetch(`/api/v1/admin${path}`, {
    method: options.method ?? 'GET',
    headers,
    cache: 'no-store',
    redirect: 'error',
    signal: options.signal ? AbortSignal.any([timeout, options.signal]) : timeout,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
  });

  if (!response.ok) {
    const error: unknown = await response.json().catch(() => null);
    if (response.status === 401) throw new Error('Use a configuration token from your local .env file.');
    if (error && typeof error === 'object' && 'message' in error && typeof error.message === 'string') {
      throw new Error(error.message);
    }
    throw new Error(`The configuration API returned HTTP ${response.status}.`);
  }

  return response.status === 204 ? (undefined as T) : response.json();
}

export const catalogIDPattern = /^[a-z0-9][a-z0-9_.-]{0,63}$/;

export function schemaKey(entry: Pick<SchemaEntry, 'event_type' | 'version'>) {
  return `${entry.event_type}:${entry.version}`;
}
