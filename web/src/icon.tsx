const paths = {
  overview: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  configuration: 'M4 6h8m4 0h4M4 12h3m4 0h9M4 18h12m4 0h.01M14 4v4M9 10v4M18 16v4',
  chevron: 'm9 6 6 6-6 6',
  refresh: 'M20 9a8 8 0 0 0-14-3L3 9m0-5v5h5m-4 6a8 8 0 0 0 14 3l3-3m-5 0h5v5',
  ingress: 'M14 4h5a1 1 0 0 1 1 1v14a1 1 0 0 1-1 1h-5M3 12h12m-5-5 5 5-5 5',
  broker: 'M4 5h16v5H4z M4 14h16v5H4z M8 7.5h.01M8 16.5h.01M16 7.5h1m-1 9h1',
  worker: 'M13 2 4 14h7l-1 8L20 10h-7z',
  delivery: 'm22 2-7 20-4-9-9-4 20-7ZM11 13l11-11',
  aggregation: 'M4 20h16M7 16v-4m5 4V5m5 11V9',
  database: 'M4 6c0-2 3.6-3 8-3s8 1 8 3-3.6 3-8 3-8-1-8-3Zm0 6c0 2 3.6 3 8 3s8-1 8-3M4 6v12c0 2 3.6 3 8 3s8-1 8-3V6',
  activity: 'M3 12h4l3-7 4 14 3-7h4',
  failure: 'M10.3 4.3 3 18a1 1 0 0 0 .9 1.5h16.2A1 1 0 0 0 21 18L13.7 4.3a2 2 0 0 0-3.4 0ZM12 9v4m0 3h.01',
  rejected: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20Zm-4-6 8-8',
  lock: 'M5 11h14v10H5z M8 11V7a4 4 0 0 1 8 0v4m-4 4v2',
  schema: 'M9 3H7a2 2 0 0 0-2 2v4l-2 3 2 3v4a2 2 0 0 0 2 2h2m6-18h2a2 2 0 0 1 2 2v4l2 3-2 3v4a2 2 0 0 1-2 2h-2',
  clock: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20Zm0-15v5l3 2',
};

export type IconName = keyof typeof paths;

export function Icon({ name }: { name: IconName }) {
  return (
    <svg
      className="icon"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.75"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d={paths[name]} />
    </svg>
  );
}
