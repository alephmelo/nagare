"use client";

import { useEffect, useState, useRef, Suspense, useCallback, useMemo } from "react";
import { useSearchParams, useRouter } from "next/navigation";
import Link from "next/link";
import dynamic from "next/dynamic";
import { apiFetch } from "../../lib/apiFetch";
import { dagHref, runAPI, runHref, runsAPI, taskAPI } from "../../lib/routes";
import { formatElapsed } from "../../lib/format";
import { useVisibilityPoll } from "../../lib/useVisibilityPoll";
import {
  Card,
  Box,
  Group,
  Badge,
  Collapse,
  Alert,
  Divider,
  Loader,
  Skeleton,
  Center,
  Button,
  Text,
  Stack,
  Progress,
  Title,
  UnstyledButton,
} from "@mantine/core";
import {
  IconRefresh,
  IconChevronDown,
  IconChevronRight,
  IconPlayerStop,
} from "@tabler/icons-react";
import { notifications } from "@mantine/notifications";
import { PageHeader } from "../../components/ui/PageHeader";
import {
  fetchRunInspection,
  inspectionCurrentTasks,
  projectInspectionTopology,
  segmentInspectionTasks,
  summarizeInspectionTasks,
  InspectionCurrentTask,
  RunInspection,
} from "../../lib/runInspection";
import { getStatusColor, getStatusLabel } from "../../components/ui/StatusBadge";
import { TaskRow } from "../../components/blocks/TaskRow";
import { TriggerBadge } from "../../components/ui/TriggerBadge";
import { RunsTable } from "../../components/blocks/RunsTable";
import { RunArtifacts } from "../../components/blocks/RunArtifacts";
import type { Run } from "../../lib/workflows";

// Live ticking elapsed timer for running tasks/runs
function LiveElapsed({ startedAt }: { startedAt: string }) {
  const [elapsed, setElapsed] = useState("");

  useEffect(() => {
    const start = new Date(startedAt).getTime();
    const update = () => {
      const seconds = Math.max(1, Math.floor((Date.now() - start) / 1000));
      setElapsed(formatElapsed(seconds));
    };
    update();
    const id = setInterval(update, 1000);
    return () => clearInterval(id);
  }, [startedAt]);

  return (
    <Text size="sm" c="dimmed" style={{ animation: "liveTick 2s ease-in-out infinite" }}>
      {elapsed}
    </Text>
  );
}

const TERMINAL_STATUSES = new Set(["success", "failed", "cancelled"]);
const AUTO_EXPAND_STATUSES = new Set(["running", "queued", "failed", "up_for_retry"]);
const RunGraph = dynamic(
  () => import("../../components/blocks/RunGraph").then((module) => module.RunGraph),
  { ssr: false, loading: () => <Skeleton height={250} mb="xl" /> }
);

function RunDetailsContent({ id }: { id: string }) {
  const searchParams = useSearchParams();
  const taskParam = searchParams.get("task");
  const router = useRouter();
  const [inspection, setInspection] = useState<RunInspection | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string>();
  const tasks = useMemo(() => (inspection ? inspectionCurrentTasks(inspection) : []), [inspection]);
  const run = inspection?.run ?? null;
  const [autoExpanded, setAutoExpanded] = useState(taskParam);
  const [expandedMap, setExpandedMap] = useState<Record<string, boolean>>({});
  const [collapsedGroups, setCollapsedGroups] = useState<Record<string, boolean>>({});
  // Refs for scrolling to a specific task
  const taskRefs = useRef<Record<string, HTMLDivElement | null>>({});
  const didScrollToTask = useRef(false);

  const refreshTasks = useVisibilityPoll({
    enabled: !run || !TERMINAL_STATUSES.has(run.status),
    intervalMs: 5000,
    onPoll: async (signal) => {
      try {
        const nextInspection = await fetchRunInspection(id, apiFetch, signal);
        if (signal.aborted) return;
        setInspection(nextInspection);
        setAutoExpanded(
          (previous) =>
            previous ??
            inspectionCurrentTasks(nextInspection).find((task) =>
              AUTO_EXPAND_STATUSES.has(task.current_attempt.status)
            )?.id ??
            null
        );
        setError(undefined);
      } catch {
        if (!signal.aborted) setError("Could not load this run.");
      } finally {
        if (!signal.aborted) setLoading(false);
      }
    },
  });

  const isTaskExpanded = useCallback(
    (task: InspectionCurrentTask) => expandedMap[task.id] ?? autoExpanded === task.id,
    [expandedMap, autoExpanded]
  );

  // Scroll to the targeted task on first load when &task= is present
  useEffect(() => {
    if (!taskParam || didScrollToTask.current || tasks.length === 0) return;
    const target = tasks.find((task) => task.id === taskParam);
    if (target && taskRefs.current[target.current_attempt.id]) {
      const timer = setTimeout(() => {
        taskRefs.current[target.current_attempt.id]?.scrollIntoView({
          behavior: "smooth",
          block: "start",
        });
        didScrollToTask.current = true;
      }, 150);
      return () => clearTimeout(timer);
    }
  }, [taskParam, tasks]);

  const topology = useMemo(
    () =>
      inspection ? projectInspectionTopology(inspection) : { nodes: [], edges: [], stages: [] },
    [inspection]
  );

  // Stable graph height — based on definition count (doesn't change as statuses update).
  const graphHeight = useMemo(() => {
    const definitions =
      inspection?.logical_tasks?.filter((task) => task.kind === "definition").length ?? 0;
    if (definitions === 0) return 250;
    return Math.max(200, Math.min(500, definitions * 80));
  }, [inspection]);

  const handleRetry = async (taskID: string) => {
    try {
      const res = await apiFetch(`${taskAPI(id, taskID)}/retry`, { method: "POST" });
      if (res.ok) {
        refreshTasks();
        notifications.show({
          title: "Task Requeued",
          message: `Sent ${taskID} back to pending.`,
          color: "green",
        });
      } else {
        notifications.show({
          title: "Retry Failed",
          message: `Could not retry ${taskID}.`,
          color: "red",
        });
      }
    } catch {
      notifications.show({
        title: "Network Error",
        message: "Could not communicate with the API.",
        color: "red",
      });
    }
  };

  const handleKillTask = async (taskID: string) => {
    try {
      const res = await apiFetch(`${taskAPI(id, taskID)}/kill`, { method: "POST" });
      if (res.ok) {
        refreshTasks();
        notifications.show({
          title: "Task Terminated",
          message: `Termination signal sent to ${taskID}.`,
          color: "orange",
        });
      } else throw new Error(`Request failed (${res.status})`);
    } catch {
      notifications.show({
        title: "Termination Failed",
        message: "Could not terminate the selected execution.",
        color: "red",
      });
    }
  };

  const handleKillRun = async () => {
    try {
      const res = await apiFetch(`${runAPI(id)}/kill`, { method: "POST" });
      if (res.ok) {
        refreshTasks();
        notifications.show({
          title: "Run Terminated",
          message: `Termination signal sent to run ${id}.`,
          color: "orange",
        });
      } else throw new Error(`Request failed (${res.status})`);
    } catch {
      notifications.show({
        title: "Termination Failed",
        message: "Could not terminate the selected execution.",
        color: "red",
      });
    }
  };

  // Compute elapsed time — use LiveElapsed component for running runs
  const staticElapsed = run
    ? run.duration_ms !== null
      ? formatElapsed(Math.max(1, Math.floor(run.duration_ms / 1000)))
      : null
    : null;

  // Update the URL &task= param when a task is expanded/collapsed
  const toggleTask = useCallback(
    (task: InspectionCurrentTask) => {
      const willExpand = !isTaskExpanded(task);
      setExpandedMap((prev) => ({ ...prev, [task.id]: willExpand }));
      const params = new URLSearchParams(window.location.search);
      if (willExpand) {
        params.set("task", task.id);
      } else if (params.get("task") === task.id) {
        params.delete("task");
      }
      router.replace(runHref(id, params.get("task") ?? undefined), { scroll: false });
    },
    [id, isTaskExpanded, router]
  );

  // Handle clicking a node in the graph — expand + scroll to that task
  const handleNodeClick = useCallback(
    (taskID: string) => {
      const task = tasks.find((candidate) => candidate.id === taskID);
      if (!task) return;
      const attemptID = task.current_attempt.id;
      const parentID = task.parent_id;
      if (parentID) setCollapsedGroups((prev) => ({ ...prev, [parentID]: false }));
      // Expand if not already
      if (!isTaskExpanded(task)) {
        toggleTask(task);
      }
      // Scroll to it
      setTimeout(() => {
        taskRefs.current[attemptID]?.scrollIntoView({ behavior: "smooth", block: "start" });
      }, 150);
    },
    [tasks, isTaskExpanded, toggleTask]
  );

  const taskSegments = useMemo(() => segmentInspectionTasks(tasks, topology), [tasks, topology]);
  const taskSummary = useMemo(() => summarizeInspectionTasks(tasks), [tasks]);

  return (
    <>
      <PageHeader
        title={id}
        showBack
        backTo="/runs/"
        subtitle={run ? `Started at ${new Date(run.created_at).toLocaleString()}` : undefined}
        badge={
          run ? (
            <Badge size="sm" color={getStatusColor(run.status)} variant="light" radius="xl">
              {getStatusLabel(run.status)}
            </Badge>
          ) : undefined
        }
        actions={
          <Group gap="sm">
            {run && run.status === "running" && (
              <Button
                variant="light"
                color="red"
                leftSection={<IconPlayerStop size={16} />}
                onClick={handleKillRun}
              >
                Kill Run
              </Button>
            )}
            <Button
              variant="light"
              leftSection={<IconRefresh size={16} />}
              onClick={refreshTasks}
              loading={loading}
            >
              Refresh
            </Button>
          </Group>
        }
      />

      {error && (
        <Alert color="red" mb="md">
          {error}
        </Alert>
      )}
      {loading && !run ? (
        <Skeleton height={72} mb="xl" radius="md" />
      ) : (
        run && (
          <Card padding="md" mb="xl">
            <Group grow>
              <div>
                <Text c="dimmed" size="xs" tt="uppercase" fw={700}>
                  Workflow
                </Text>
                <Text
                  fw={600}
                  size="sm"
                  mt={4}
                  style={{
                    cursor: "pointer",
                    textDecoration: "underline",
                    textUnderlineOffset: "3px",
                  }}
                  component={Link}
                  href={dagHref(run.dag_id)}
                >
                  {run.dag_id}
                </Text>
              </div>
              <div>
                <Text c="dimmed" size="xs" tt="uppercase" fw={700}>
                  Trigger
                </Text>
                <TriggerBadge trigger={run.trigger_type} />
              </div>
              <div>
                <Text c="dimmed" size="xs" tt="uppercase" fw={700}>
                  Started At
                </Text>
                <Text fw={600} size="sm" mt={4}>
                  {new Date(run.created_at).toLocaleString()}
                </Text>
              </div>
              <div>
                <Text c="dimmed" size="xs" tt="uppercase" fw={700}>
                  Duration
                </Text>
                <Box mt={4}>
                  {run.status === "running" ? (
                    <LiveElapsed startedAt={run.created_at} />
                  ) : (
                    <Text fw={600} size="sm">
                      {staticElapsed ?? "—"}
                    </Text>
                  )}
                </Box>
              </div>
              <div>
                <Text c="dimmed" size="xs" tt="uppercase" fw={700}>
                  Tasks
                </Text>
                <Group gap={4} mt={4}>
                  {taskSummary.success > 0 && (
                    <Badge size="xs" color="green" variant="light">
                      {taskSummary.success} ok
                    </Badge>
                  )}
                  {taskSummary.failed > 0 && (
                    <Badge size="xs" color="red" variant="light">
                      {taskSummary.failed} failed
                    </Badge>
                  )}
                  {taskSummary.running > 0 && (
                    <Badge size="xs" color="blue" variant="light">
                      {taskSummary.running} running
                    </Badge>
                  )}
                  {taskSummary.retry > 0 && (
                    <Badge size="xs" color="orange" variant="light">
                      {taskSummary.retry} retry
                    </Badge>
                  )}
                  {tasks.length === 0 && (
                    <Text size="xs" c="dimmed">
                      —
                    </Text>
                  )}
                </Group>
              </div>
            </Group>
            {/* Progress bar for running runs */}
            {run.status === "running" && taskSummary.total > 0 && (
              <Box mt="sm">
                <Group justify="space-between" mb={4}>
                  <Text size="xs" c="dimmed">
                    {taskSummary.completed} of {taskSummary.total} tasks complete
                  </Text>
                  <Text size="xs" c="dimmed">
                    {Math.round(taskSummary.progress_percent)}%
                  </Text>
                </Group>
                <Progress value={taskSummary.progress_percent} color="blue" size="sm" radius="xl" />
              </Box>
            )}
          </Card>
        )
      )}

      {topology.nodes.length > 0 && (
        <RunGraph topology={topology} height={graphHeight} onTaskClick={handleNodeClick} />
      )}

      {run && <RunArtifacts runID={run.id} />}

      <Title order={4} mb="md" c="dimmed">
        Task Execution Log
      </Title>
      {loading && tasks.length === 0 ? (
        <Stack gap="xs">
          <Skeleton height={56} radius="md" />
          <Skeleton height={56} radius="md" />
          <Skeleton height={56} radius="md" />
        </Stack>
      ) : tasks.length === 0 ? (
        <Card padding="xl">
          <Center>
            <Text c="dimmed">No tasks found for this run.</Text>
          </Center>
        </Card>
      ) : (
        <Stack gap={0}>
          {taskSegments.map((seg, idx) => {
            // Stage divider: insert when depth changes from previous segment
            const prevDepth = idx > 0 ? taskSegments[idx - 1].depth : seg.depth;
            const showDivider = idx > 0 && seg.depth !== prevDepth;

            if (seg.kind === "single") {
              const attemptID = seg.task.current_attempt.id;
              return (
                <Box key={seg.task.id}>
                  {showDivider && (
                    <Divider
                      my="sm"
                      color="var(--mantine-color-default-border)"
                      style={{ opacity: 0.5 }}
                    />
                  )}
                  <Box mb="xs">
                    <TaskRow
                      task={seg.task}
                      runID={id}
                      expanded={isTaskExpanded(seg.task)}
                      onToggleExpand={() => toggleTask(seg.task)}
                      onRetry={handleRetry}
                      onKill={handleKillTask}
                      taskRef={(el) => {
                        taskRefs.current[attemptID] = el;
                      }}
                    />
                  </Box>
                </Box>
              );
            }

            // Map group: parent with collapsible children
            const { parent, children } = seg;
            const parentAttemptID = parent.current_attempt.id;
            const isGroupCollapsed =
              collapsedGroups[parent.id] ?? !children.some((child) => child.id === autoExpanded);
            const childSuccess = children.filter(
              (child) => child.current_attempt.status === "success"
            ).length;
            const childFailed = children.filter(
              (child) => child.current_attempt.status === "failed"
            ).length;
            const childRunning = children.filter(
              (child) => child.current_attempt.status === "running"
            ).length;

            return (
              <Box key={parent.id}>
                {showDivider && (
                  <Divider
                    my="sm"
                    color="var(--mantine-color-default-border)"
                    style={{ opacity: 0.5 }}
                  />
                )}
                {/* Map group: parent + children toggle + collapsible children
                    wrapped in a single bordered container */}
                <Card
                  padding="0"
                  mb="xs"
                  style={{
                    border: "1px solid var(--mantine-color-default-border)",
                    overflow: "hidden",
                  }}
                >
                  {/* Parent task row (rendered without its own Card border) */}
                  <TaskRow
                    task={parent}
                    runID={id}
                    expanded={isTaskExpanded(parent)}
                    onToggleExpand={() => toggleTask(parent)}
                    onRetry={handleRetry}
                    onKill={handleKillTask}
                    taskRef={(el) => {
                      taskRefs.current[parentAttemptID] = el;
                    }}
                    borderless
                  />
                  {/* Children toggle footer */}
                  <UnstyledButton
                    type="button"
                    aria-label={`Mapped tasks for ${parent.id}`}
                    aria-expanded={!isGroupCollapsed}
                    w="100%"
                    px="md"
                    py={6}
                    style={{
                      cursor: "pointer",
                      borderTop: "1px solid var(--mantine-color-default-border)",
                      background: "var(--log-bg)",
                      userSelect: "none",
                    }}
                    onClick={() =>
                      setCollapsedGroups((prev) => ({
                        ...prev,
                        [parent.id]: !isGroupCollapsed,
                      }))
                    }
                  >
                    <Group gap="xs">
                      {isGroupCollapsed ? (
                        <IconChevronRight size={14} />
                      ) : (
                        <IconChevronDown size={14} />
                      )}
                      <Text size="xs" c="dimmed" fw={500}>
                        {children.length} map {children.length === 1 ? "child" : "children"}
                      </Text>
                      {childSuccess > 0 && (
                        <Badge size="xs" variant="dot" color="green">
                          {childSuccess}
                        </Badge>
                      )}
                      {childFailed > 0 && (
                        <Badge size="xs" variant="dot" color="red">
                          {childFailed}
                        </Badge>
                      )}
                      {childRunning > 0 && (
                        <Badge size="xs" variant="dot" color="blue">
                          {childRunning}
                        </Badge>
                      )}
                    </Group>
                  </UnstyledButton>
                  {/* Collapsible children list */}
                  <Collapse in={!isGroupCollapsed}>
                    <Box
                      px="sm"
                      pb="sm"
                      pt={4}
                      style={{
                        borderTop: "1px solid var(--mantine-color-default-border)",
                      }}
                    >
                      <Stack gap={4}>
                        {children.map((child) => {
                          const childAttemptID = child.current_attempt.id;
                          return (
                            <TaskRow
                              key={child.id}
                              task={child}
                              runID={id}
                              expanded={!isGroupCollapsed && isTaskExpanded(child)}
                              onToggleExpand={() => toggleTask(child)}
                              onRetry={handleRetry}
                              onKill={handleKillTask}
                              taskRef={(el) => {
                                taskRefs.current[childAttemptID] = el;
                              }}
                            />
                          );
                        })}
                      </Stack>
                    </Box>
                  </Collapse>
                </Card>
              </Box>
            );
          })}
        </Stack>
      )}
    </>
  );
}

// ---------------------------------------------------------------------------
// Runs List View (no ?id param)
// ---------------------------------------------------------------------------
function RunListContent() {
  const [runs, setRuns] = useState<Run[]>([]);
  const [dags, setDags] = useState<{ ID: string }[]>([]);
  const [totalRuns, setTotalRuns] = useState(0);
  const [loading, setLoading] = useState(true);
  const [page, setPage] = useState(1);
  const [dagFilter, setDagFilter] = useState<string | null>("all");
  const [statusFilter, setStatusFilter] = useState<string | null>("all");
  const [triggerFilter, setTriggerFilter] = useState<string | null>("all");
  const limit = 20;

  const url = runsAPI({ page, limit, dagFilter, statusFilter, triggerFilter });
  const refreshRuns = useVisibilityPoll({
    intervalMs: 5000,
    requestKey: url,
    onPoll: async (signal) => {
      try {
        const response = await apiFetch(url, { signal });
        if (!response.ok) return;
        const data = await response.json();
        if (signal.aborted) return;
        setRuns(Array.isArray(data.data) ? data.data : []);
        setTotalRuns(data.total ?? 0);
      } catch (error) {
        if (!signal.aborted) console.error("Failed to fetch runs", error);
      } finally {
        if (!signal.aborted) setLoading(false);
      }
    },
  });

  useEffect(() => {
    const controller = new AbortController();
    async function loadDags() {
      try {
        const response = await apiFetch("/api/dags", { signal: controller.signal });
        if (!response.ok) return;
        const data = await response.json();
        if (!controller.signal.aborted) setDags(Array.isArray(data) ? data : []);
      } catch (error) {
        if (!controller.signal.aborted) console.error("Failed to fetch workflows", error);
      }
    }
    void loadDags();
    return () => controller.abort();
  }, []);

  return (
    <>
      <PageHeader
        title="Runs"
        actions={
          <Button leftSection={<IconRefresh size={16} />} variant="light" onClick={refreshRuns}>
            Refresh
          </Button>
        }
      />

      <RunsTable
        runs={runs}
        loading={loading}
        dags={dags}
        totalRuns={totalRuns}
        limit={limit}
        page={page}
        onPageChange={setPage}
        dagFilter={dagFilter}
        onDagFilterChange={setDagFilter}
        statusFilter={statusFilter}
        onStatusFilterChange={setStatusFilter}
        triggerFilter={triggerFilter}
        onTriggerFilterChange={setTriggerFilter}
        onRunKilled={refreshRuns}
      />
    </>
  );
}

// ---------------------------------------------------------------------------
// Root export: switch between list and detail based on ?id param
// ---------------------------------------------------------------------------
function RunsPageContent() {
  const searchParams = useSearchParams();
  const id = searchParams.get("id");
  return id ? <RunDetailsContent key={id} id={id} /> : <RunListContent />;
}

export default function RunDetails() {
  return (
    <Suspense
      fallback={
        <Center h={200}>
          <Loader color="blue" />
        </Center>
      }
    >
      <RunsPageContent />
    </Suspense>
  );
}
