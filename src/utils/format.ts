export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const tb = bytes / 1024 ** 4;
  if (tb >= 1) return `${tb.toFixed(2)} TB`;
  const gb = bytes / 1024 ** 3;
  if (gb >= 1) return `${gb.toFixed(1)} GB`;
  const mb = bytes / 1024 ** 2;
  if (mb >= 1) return `${mb.toFixed(1)} MB`;
  const kb = bytes / 1024;
  if (kb >= 1) return `${kb >= 10 ? Math.round(kb) : kb.toFixed(1)} KB`;
  return `${Math.round(bytes)} B`;
}

export function formatSpeed(bps: number): string {
  if (!Number.isFinite(bps) || bps <= 0) return "0 B/s";
  const gb = bps / 1024 ** 3;
  if (gb >= 1) return `${gb.toFixed(2)} GB/s`;
  const mb = bps / 1024 ** 2;
  if (mb >= 1) return `${mb.toFixed(1)} MB/s`;
  const kb = bps / 1024;
  if (kb >= 1) return `${Math.round(kb)} KB/s`;
  return `${Math.max(1, Math.round(bps))} B/s`;
}

export function formatCount(count: number): string {
  if (!Number.isFinite(count) || count < 0) return "0";
  return Math.round(count).toLocaleString("en-US");
}

export function formatPercent(value: number): string {
  if (!Number.isFinite(value)) return "0%";
  return `${Math.round(Math.min(100, Math.max(0, value)))}%`;
}

export function shortTicket(ticket: string): string {
  if (ticket.length <= 40) return ticket;
  return `${ticket.slice(0, 26)}…${ticket.slice(-10)}`;
}

export function baseName(path: string): string {
  const clean = path.replace(/[\\/]+$/, "");
  const parts = clean.split(/[\\/]/);
  return parts[parts.length - 1] || clean;
}

export function percentOf(done: number, total: number): number {
  if (!Number.isFinite(total) || total <= 0) return 0;
  return Math.min(100, Math.max(0, (done / total) * 100));
}
