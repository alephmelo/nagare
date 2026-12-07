import { fireEvent, render, screen } from "@testing-library/react";
import { MantineProvider } from "@mantine/core";
import { afterEach, expect, it, vi } from "vitest";
import { RunArtifacts } from "./RunArtifacts";

afterEach(() => vi.restoreAllMocks());

it("loads artifacts only when opened and displays their exact producer and reference", async () => {
  vi.spyOn(document, "hidden", "get").mockReturnValue(false);
  const uri = "artifact://workflow/build-report.json";
  const digest = "sha256:" + "1".repeat(64);
  const fetcher = vi.spyOn(globalThis, "fetch").mockResolvedValue(
    Response.json([
      {
        id: "build-report",
        kind: "test-report",
        media_type: "application/json",
        digest,
        size_bytes: 432,
        producer: { task_attempt_id: "run_build[0]@g2_2" },
        created_at: "2026-03-01T10:00:00Z",
        location: { kind: "external", uri },
      },
    ])
  );
  render(
    <MantineProvider env="test">
      <RunArtifacts runID="run" />
    </MantineProvider>
  );
  expect(fetcher).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole("button", { name: "Artifacts" }));
  expect(await screen.findByText("build-report")).toBeVisible();
  expect(screen.getByText("Task attempt run_build[0]@g2_2")).toBeVisible();
  expect(screen.getByText(digest)).toBeVisible();
  expect(screen.getByText(uri)).toBeVisible();
  expect(screen.queryByRole("link", { name: uri })).toBeNull();
  expect(fetcher.mock.calls.map(([url]) => url)).toEqual(["/api/runs/run/artifacts"]);
});
