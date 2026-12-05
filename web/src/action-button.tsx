import type { ButtonHTMLAttributes } from 'react';

type ActionButtonProps = ButtonHTMLAttributes<HTMLButtonElement> & {
  busy: boolean;
  busyLabel: string;
};

export function ActionButton({ busy, busyLabel, children, disabled, ...props }: ActionButtonProps) {
  return (
    <button {...props} disabled={disabled || busy} aria-busy={busy || undefined}>
      {busy ? <><span className="spinner" aria-hidden="true" /> {busyLabel}</> : children}
    </button>
  );
}

export function LoadingStatus({ children }: { children: string }) {
  return <p className="loading-status" role="status"><span className="spinner" aria-hidden="true" /> {children}</p>;
}
