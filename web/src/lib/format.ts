export function formatElapsed(seconds: number): string {
  if (!Number.isFinite(seconds)) return "—";
  const elapsed = Math.max(0, Math.floor(seconds));
  if (elapsed >= 3600)
    return `${Math.floor(elapsed / 3600)}h ${Math.floor((elapsed % 3600) / 60)}m`;
  if (elapsed >= 60) return `${Math.floor(elapsed / 60)}m ${elapsed % 60}s`;
  return `${elapsed}s`;
}

export function formatDurationMs(durationMs: number): string {
  return durationMs >= 1000 ? `${(durationMs / 1000).toFixed(1)}s` : `${durationMs}ms`;
}
