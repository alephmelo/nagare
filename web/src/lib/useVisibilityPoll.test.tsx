import { act, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { useState } from "react";
import { useVisibilityPoll } from "./useVisibilityPoll";

beforeEach(() => vi.useFakeTimers());
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

it("keeps polling at the interval when fetched runs update, then stops at completion", async () => {
  let hidden = true;
  vi.spyOn(document, "hidden", "get").mockImplementation(() => hidden);
  const fetchRun = vi
    .fn()
    .mockResolvedValueOnce({ status: "running" })
    .mockResolvedValueOnce({ status: "running" })
    .mockResolvedValueOnce({ status: "success" });

  function RunStatus() {
    const [run, setRun] = useState<{ status: string } | null>(null);
    useVisibilityPoll({
      enabled: run?.status !== "success",
      intervalMs: 5000,
      onPoll: async (signal) => setRun(await fetchRun(signal)),
    });
    return <p>{run?.status ?? "Loading"}</p>;
  }

  render(<RunStatus />);
  expect(fetchRun).not.toHaveBeenCalled();
  await act(async () => {
    hidden = false;
    document.dispatchEvent(new Event("visibilitychange"));
  });
  expect(screen.getByText("running")).toBeVisible();
  await act(() => vi.advanceTimersByTimeAsync(4999));
  expect(fetchRun).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(1));
  expect(fetchRun).toHaveBeenCalledTimes(2);
  await act(() => vi.advanceTimersByTimeAsync(5000));
  expect(screen.getByText("success")).toBeVisible();
  await act(() => vi.advanceTimersByTimeAsync(15000));
  expect(fetchRun).toHaveBeenCalledTimes(3);
});

it("skips an overlapping poll and cancels work when the requested view changes", async () => {
  vi.spyOn(document, "hidden", "get").mockReturnValue(false);
  const requests: { id: string; signal: AbortSignal }[] = [];

  function Run({ id }: { id: string }) {
    useVisibilityPoll({
      intervalMs: 5000,
      requestKey: id,
      onPoll: (signal) => {
        requests.push({ id, signal });
        return new Promise<void>((resolve) => {
          signal.addEventListener("abort", () => resolve(), { once: true });
        });
      },
    });
    return <p>{id}</p>;
  }

  const view = render(<Run id="first" />);
  await act(() => vi.advanceTimersByTimeAsync(15000));
  expect(requests.map(({ id }) => id)).toEqual(["first"]);
  view.rerender(<Run id="second" />);
  expect(requests[0].signal.aborted).toBe(true);
  expect(requests.map(({ id }) => id)).toEqual(["first", "second"]);
  view.unmount();
  expect(requests[1].signal.aborted).toBe(true);
});
