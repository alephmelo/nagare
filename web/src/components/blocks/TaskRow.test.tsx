import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MantineProvider } from "@mantine/core";
import { afterEach, expect, it, vi } from "vitest";
import { setAPIKey } from "../../lib/apiFetch";
import type { InspectionAttempt, InspectionCurrentTask } from "../../lib/runInspection";
import { TaskRow } from "./TaskRow";

afterEach(() => {
  vi.restoreAllMocks();
  setAPIKey(null);
});

it("shows previous and current attempt output after a retry", async () => {
  const encoder = new TextEncoder();
  const first: InspectionAttempt = {
    id: "attempt-1",
    task_id: "build",
    attempt: 1,
    generation: 1,
    display_sequence: 1,
    status: "failed",
    command: "make build",
    item_value: null,
    created_at: "2026-03-01T10:00:00Z",
    updated_at: "2026-03-01T10:01:00Z",
    started_at: "2026-03-01T10:00:01Z",
    completed_at: "2026-03-01T10:01:00Z",
    duration_ms: 59000,
    logs: { task_attempt_id: "attempt-1", exact: true },
  };
  const second: InspectionAttempt = {
    ...first,
    id: "attempt-2",
    attempt: 2,
    display_sequence: 2,
    status: "running",
    completed_at: null,
    duration_ms: null,
    logs: { task_attempt_id: "attempt-2", exact: true },
  };

  const fetcher = vi.spyOn(globalThis, "fetch").mockImplementation(async (url) => {
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        if (String(url).includes("attempt-1")) {
          controller.enqueue(encoder.encode("data: Initial build failed\n\n"));
        } else {
          controller.enqueue(encoder.encode("data: Build re"));
          controller.enqueue(encoder.encode("started\r\n\r\n"));
        }
        controller.close();
      },
    });
    return new Response(body, { headers: { "Content-Type": "text/event-stream" } });
  });
  setAPIKey("operator-key");

  function row(current: InspectionAttempt, attempts: InspectionAttempt[]) {
    const task: InspectionCurrentTask = {
      id: "build",
      kind: "definition",
      dependencies: [],
      command: "make build",
      current_attempt: current,
      attempts,
    };
    return (
      <MantineProvider env="test">
        <TaskRow
          task={task}
          runID="run-1"
          expanded
          onToggleExpand={() => {}}
          onRetry={() => {}}
          onKill={() => {}}
        />
      </MantineProvider>
    );
  }

  const view = render(row(first, [first]));
  expect(await screen.findByText("Initial build failed")).toBeVisible();
  view.rerender(row(second, [first, second]));

  expect(await screen.findByText("Build restarted")).toBeVisible();
  expect(screen.queryByText("Initial build failed")).toBeNull();
  expect(screen.getByRole("tab", { name: "Attempt #2" })).toHaveAttribute("aria-selected", "true");
  expect(fetcher.mock.calls.map(([url]) => url)).toEqual([
    "/api/runs/run-1/tasks/attempt-1/logs?exact=true",
    "/api/runs/run-1/tasks/attempt-2/logs?exact=true",
  ]);
  expect(new Headers(fetcher.mock.calls[1][1]?.headers).get("Authorization")).toBe(
    "Bearer operator-key"
  );

  fireEvent.click(screen.getByRole("tab", { name: "Attempt #1" }));
  await waitFor(() => expect(screen.getByText("Initial build failed")).toBeVisible());
  expect(screen.queryByText("Build restarted")).toBeNull();
});
