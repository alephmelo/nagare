import { useCallback, useEffect, useRef } from "react";

interface VisibilityPollOptions {
  enabled?: boolean;
  intervalMs: number;
  requestKey?: string;
  onPoll: (signal: AbortSignal) => Promise<void>;
}

export function useVisibilityPoll({
  enabled = true,
  intervalMs,
  requestKey,
  onPoll,
}: VisibilityPollOptions): () => void {
  const latestPoll = useRef(onPoll);
  const refresh = useRef<() => void>(() => {});

  useEffect(() => {
    latestPoll.current = onPoll;
  }, [onPoll]);

  useEffect(() => {
    let active: AbortController | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let closed = false;

    async function poll() {
      if (document.hidden || active) return;
      const request = new AbortController();
      active = request;
      try {
        await latestPoll.current(request.signal);
      } catch (error) {
        if (!request.signal.aborted) console.error("Polling failed", error);
      } finally {
        if (active === request) {
          active = undefined;
          if (!closed && enabled && !document.hidden) timer = setTimeout(tick, intervalMs);
        }
      }
    }

    refresh.current = () => {
      clearTimeout(timer);
      active?.abort();
      active = undefined;
      void poll();
    };

    const tick = () => void poll();
    const onVisibilityChange = () => {
      clearTimeout(timer);
      tick();
    };
    if (enabled) {
      document.addEventListener("visibilitychange", onVisibilityChange);
      tick();
    }

    return () => {
      closed = true;
      refresh.current = () => {};
      active?.abort();
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", onVisibilityChange);
    };
  }, [enabled, intervalMs, requestKey]);

  return useCallback(() => refresh.current(), []);
}
