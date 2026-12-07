import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MantineProvider } from "@mantine/core";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AuthProvider } from "./AuthProvider";
import { apiFetch } from "../lib/apiFetch";

function renderDashboard() {
  return render(
    <MantineProvider env="test">
      <AuthProvider>
        <button onClick={() => void apiFetch("/api/dags")}>Load workflows</button>
      </AuthProvider>
    </MantineProvider>
  );
}

afterEach(() => {
  vi.restoreAllMocks();
  localStorage.clear();
});

describe("dashboard authentication", () => {
  it("recovers when the API starts requiring a key and probes only once on sign-in", async () => {
    let requiresKey = false;
    const fetcher = vi.spyOn(globalThis, "fetch").mockImplementation(async (_, init) => {
      const key = new Headers(init?.headers).get("Authorization");
      return new Response(null, {
        status: !requiresKey || key === "Bearer dashboard-key" ? 200 : 401,
      });
    });

    localStorage.setItem("nagare_api_key", "old-key");
    renderDashboard();
    const loadWorkflows = await screen.findByRole("button", { name: "Load workflows" });
    expect(localStorage.getItem("nagare_api_key")).toBeNull();

    requiresKey = true;
    fireEvent.click(loadWorkflows);
    fireEvent.change(await screen.findByLabelText("API Key"), {
      target: { value: "dashboard-key" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Connect" }));

    fireEvent.click(await screen.findByRole("button", { name: "Load workflows" }));
    await waitFor(() => expect(fetcher).toHaveBeenCalledTimes(4));
    expect(fetcher.mock.calls.map(([url]) => url)).toEqual([
      "/api/stats",
      "/api/dags",
      "/api/stats",
      "/api/dags",
    ]);
    expect(new Headers(fetcher.mock.calls[3][1]?.headers).get("Authorization")).toBe(
      "Bearer dashboard-key"
    );
    expect(localStorage.getItem("nagare_api_key")).toBeNull();
  });

  it("lets a user retry after a transient connection failure", async () => {
    vi.spyOn(globalThis, "fetch")
      .mockRejectedValueOnce(new TypeError("disconnected"))
      .mockResolvedValueOnce(new Response(null, { status: 200 }));
    renderDashboard();
    expect(await screen.findByRole("status")).toHaveTextContent("Could not reach the Nagare API.");
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("button", { name: "Load workflows" })).toBeVisible();
  });
});
