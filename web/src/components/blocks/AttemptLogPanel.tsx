"use client";

import { useEffect, useRef, useState } from "react";
import { Stack, Text } from "@mantine/core";
import { apiFetch } from "../../lib/apiFetch";
import {
  inspectionAttemptDuration,
  inspectionLogStreamURL,
  type InspectionAttempt,
} from "../../lib/runInspection";
import { LogTail, readTaskLogEvents } from "../../lib/taskLogStream";
import { formatDurationMs } from "../../lib/format";
import { LogTerminal } from "./LogTerminal";

interface LogSnapshot {
  url: string;
  text: string;
  truncated: boolean;
  error?: string;
}

function useAttemptLog(url: string | null, isLive: boolean) {
  const [snapshot, setSnapshot] = useState<LogSnapshot>();

  useEffect(() => {
    if (!url) return;
    const controller = new AbortController();
    const { signal } = controller;
    let frame = 0;
    let retry: ReturnType<typeof setTimeout>;
    let retries = 0;

    async function read(streamURL: string) {
      const tail = new LogTail();
      const publish = (error?: string) => {
        cancelAnimationFrame(frame);
        frame = 0;
        if (!signal.aborted) {
          setSnapshot({ url: streamURL, text: tail.text(), truncated: tail.truncated, error });
        }
      };
      try {
        const response = await apiFetch(streamURL, {
          signal,
          headers: { Accept: "text/event-stream" },
        });
        if (signal.aborted) return;
        if (response.status === 401) return;
        if (!response.ok || !response.body) {
          await response.body?.cancel();
          if (response.status >= 500) throw new Error("Log endpoint unavailable");
          publish(`Could not load these logs (${response.status}).`);
          return;
        }

        await readTaskLogEvents(
          response.body,
          (line) => {
            tail.append(line);
            if (!frame) frame = requestAnimationFrame(() => publish());
          },
          () => {
            tail.truncated = true;
          }
        );
        publish();
      } catch {
        if (signal.aborted) return;
        cancelAnimationFrame(frame);
        frame = 0;
        if (retries < 3) {
          retry = setTimeout(() => void read(streamURL), 1000 * 2 ** retries);
          retries++;
        } else {
          publish("The log connection was interrupted.");
        }
      }
    }

    void read(url);
    return () => {
      controller.abort();
      cancelAnimationFrame(frame);
      clearTimeout(retry);
    };
    // On completion, replace the live tail with durable logs. A slow live
    // consumer might have missed lines while the task was producing them.
  }, [url, isLive]);

  return snapshot?.url === url ? snapshot : undefined;
}

export function AttemptLogPanel({
  attempt,
  runID,
  showDetails = false,
}: {
  attempt: InspectionAttempt;
  runID: string;
  showDetails?: boolean;
}) {
  const isLive = attempt.status === "running";
  const hasStarted = attempt.status !== "pending" && attempt.status !== "queued";
  const url =
    hasStarted && (isLive || attempt.output === undefined)
      ? inspectionLogStreamURL(runID, attempt.logs)
      : null;
  const snapshot = useAttemptLog(url, isLive);
  const output = snapshot?.text || attempt.output || "";
  const logRef = useRef<HTMLElement>(null);
  const duration = inspectionAttemptDuration(attempt);

  useEffect(() => {
    if (isLive && logRef.current) logRef.current.scrollTop = logRef.current.scrollHeight;
  }, [output, isLive]);

  return (
    <>
      {showDetails && (
        <Stack gap={2} mb="xs">
          <Text size="xs" c="dimmed">
            Generation {attempt.generation} · generation attempt #{attempt.attempt}
          </Text>
          <Text size="xs" c="dimmed">
            Updated {new Date(attempt.updated_at).toLocaleString()}
            {attempt.started_at
              ? ` · Started ${new Date(attempt.started_at).toLocaleString()}`
              : ""}
            {attempt.completed_at
              ? ` · Completed ${new Date(attempt.completed_at).toLocaleString()}`
              : ""}
            {duration !== null ? ` · ${formatDurationMs(duration)}` : ""}
          </Text>
          {attempt.item_value !== null && (
            <Text size="xs" c="dimmed">
              Item: {attempt.item_value}
            </Text>
          )}
        </Stack>
      )}
      {attempt.command && <LogTerminal label="Command" content={attempt.command} />}
      {snapshot?.truncated && (
        <Text size="xs" mb="xs" c="dimmed">
          Showing the most recent output.
        </Text>
      )}
      {snapshot?.error && (
        <Text role="status" size="xs" mb="xs" c="red">
          {snapshot.error}
        </Text>
      )}
      <LogTerminal
        ref={logRef}
        isLive={isLive}
        content={
          output ||
          (isLive ? "Waiting for output…" : url && !snapshot ? "Loading output…" : "No output.")
        }
        isFailed={attempt.status === "failed"}
      />
    </>
  );
}
