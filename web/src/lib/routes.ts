export function dagAPI(id: string): string {
  return `/api/dags/${encodeURIComponent(id)}`;
}

export function runAPI(id: string): string {
  return `/api/runs/${encodeURIComponent(id)}`;
}

export function taskAPI(runID: string, taskID: string): string {
  return `${runAPI(runID)}/tasks/${encodeURIComponent(taskID)}`;
}

export function dagHref(id: string): string {
  return `/dags/?${new URLSearchParams({ id })}`;
}

export function runHref(id: string, taskID?: string): string {
  const params = new URLSearchParams({ id });
  if (taskID) params.set("task", taskID);
  return `/runs/?${params}`;
}

interface RunFilters {
  page: number;
  limit: number;
  dagFilter?: string | null;
  statusFilter?: string | null;
  triggerFilter?: string | null;
}

export function runsAPI({
  page,
  limit,
  dagFilter = "all",
  statusFilter = "all",
  triggerFilter = "all",
}: RunFilters): string {
  const params = new URLSearchParams({
    page: String(page),
    limit: String(limit),
    dag_id: dagFilter || "all",
    status: statusFilter || "all",
    trigger: triggerFilter || "all",
  });
  return `/api/runs?${params}`;
}
