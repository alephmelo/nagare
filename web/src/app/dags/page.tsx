"use client";

import { Suspense, useEffect, useState } from "react";
import { useSearchParams } from "next/navigation";
import Link from "next/link";
import dynamic from "next/dynamic";
import { dagAPI, dagHref, runsAPI } from "../../lib/routes";
import { apiFetch } from "../../lib/apiFetch";
import { useVisibilityPoll } from "../../lib/useVisibilityPoll";
import {
  Title,
  Card,
  Table,
  Badge,
  Text,
  Group,
  Button,
  Grid,
  Skeleton,
  Alert,
  List,
  Tabs,
  ScrollArea,
} from "@mantine/core";
import { IconAlertCircle, IconRefresh } from "@tabler/icons-react";
import { PageHeader } from "../../components/ui/PageHeader";
import { RunsTable } from "../../components/blocks/RunsTable";
import { TriggerWorkflowButton, WorkflowRowActions } from "../../components/blocks/WorkflowActions";
import type { ExecutionRuntimeTask } from "../../lib/executionTopology";
import { fetchRunInspection, inspectionCurrentTasks } from "../../lib/runInspection";
import { YamlSource } from "../../components/blocks/YamlSource";

import type { Dag, Run } from "../../lib/workflows";

const DagGraph = dynamic(
  () => import("../../components/blocks/DagGraph").then((module) => module.DagGraph),
  { ssr: false, loading: () => <Skeleton height={400} /> }
);

// ---------------------------------------------------------------------------
// DAG List View (no ?id param)
// ---------------------------------------------------------------------------
function DagListContent() {
  const [dags, setDags] = useState<Dag[]>([]);
  const [dagErrors, setDagErrors] = useState<Record<string, string>>({});
  const [loading, setLoading] = useState(true);

  const refresh = useVisibilityPoll({
    intervalMs: 5000,
    onPoll: async (signal) => {
      try {
        const [dagsRes, errorsRes] = await Promise.all([
          apiFetch("/api/dags", { signal }),
          apiFetch("/api/dags/errors", { signal }),
        ]);
        const [workflows, errors] = await Promise.all([
          dagsRes.ok ? dagsRes.json() : undefined,
          errorsRes.ok ? errorsRes.json() : undefined,
        ]);
        if (signal.aborted) return;
        if (dagsRes.ok) setDags(Array.isArray(workflows) ? workflows : []);
        if (errorsRes.ok) setDagErrors(errors ?? {});
      } catch (error) {
        if (!signal.aborted) console.error("Failed to fetch workflows", error);
      } finally {
        if (!signal.aborted) setLoading(false);
      }
    },
  });

  const onPaused = (id: string, paused: boolean) => {
    setDags((previous) =>
      previous.map((dag) => (dag.ID === id ? { ...dag, Paused: paused } : dag))
    );
    refresh();
  };

  return (
    <>
      <PageHeader
        title="Workflows"
        actions={
          <Button leftSection={<IconRefresh size={16} />} variant="light" onClick={refresh}>
            Refresh
          </Button>
        }
      />

      {Object.keys(dagErrors).length > 0 && (
        <Alert
          variant="light"
          color="red"
          title="DAG Validation Errors"
          icon={<IconAlertCircle />}
          mb="xl"
        >
          <Text size="sm" mb="xs">
            Problematic DAG configurations:
          </Text>
          <List size="sm" spacing="xs">
            {Object.entries(dagErrors).map(([file, err]) => (
              <List.Item key={file}>
                <strong>{file}</strong>:{" "}
                <Text span c="dimmed" fs="italic">
                  {err}
                </Text>
              </List.Item>
            ))}
          </List>
        </Alert>
      )}

      {loading && dags.length === 0 ? (
        <Skeleton height={300} radius="md" />
      ) : (
        <Card padding="0" style={{ overflow: "hidden" }}>
          <Table.ScrollContainer minWidth={600}>
            <Table verticalSpacing="sm" horizontalSpacing="md" striped highlightOnHover>
              <Table.Thead>
                <Table.Tr>
                  <Table.Th
                    style={{ borderBottom: "2px solid var(--mantine-color-default-border)" }}
                  >
                    <Text size="sm" fw={700}>
                      Workflow
                    </Text>
                  </Table.Th>
                  <Table.Th
                    style={{ borderBottom: "2px solid var(--mantine-color-default-border)" }}
                  >
                    <Text size="sm" fw={700}>
                      Schedule
                    </Text>
                  </Table.Th>
                  <Table.Th
                    style={{ borderBottom: "2px solid var(--mantine-color-default-border)" }}
                  >
                    <Text size="sm" fw={700}>
                      Tasks
                    </Text>
                  </Table.Th>
                  <Table.Th
                    style={{
                      borderBottom: "2px solid var(--mantine-color-default-border)",
                      width: "110px",
                      textAlign: "right",
                    }}
                  >
                    <Text size="sm" fw={700}>
                      Actions
                    </Text>
                  </Table.Th>
                </Table.Tr>
              </Table.Thead>
              <Table.Tbody>
                {dags?.map((dag) => (
                  <Table.Tr
                    key={dag.ID}
                    className="row-hover"
                    style={{ opacity: dag.Paused ? 0.6 : 1 }}
                  >
                    <Table.Td>
                      <Text component={Link} href={dagHref(dag.ID)} fw={600} size="sm">
                        {dag.ID}
                      </Text>
                      <Text
                        size="xs"
                        c="dimmed"
                        mt={2}
                        style={{
                          maxWidth: "500px",
                          whiteSpace: "nowrap",
                          overflow: "hidden",
                          textOverflow: "ellipsis",
                        }}
                      >
                        {dag.Description}
                      </Text>
                    </Table.Td>
                    <Table.Td>
                      {dag.Paused ? (
                        <Badge variant="light" color="yellow" size="sm" radius="xl">
                          Paused
                        </Badge>
                      ) : (
                        <Badge variant="light" color="blue" size="sm" radius="xl">
                          {dag.Schedule}
                        </Badge>
                      )}
                    </Table.Td>
                    <Table.Td>
                      <Text size="sm" c="dimmed">
                        {dag.Tasks?.length ?? 0} task{dag.Tasks?.length !== 1 ? "s" : ""}
                      </Text>
                    </Table.Td>
                    <Table.Td align="right">
                      <WorkflowRowActions dag={dag} onPaused={onPaused} />
                    </Table.Td>
                  </Table.Tr>
                ))}
                {(!dags || dags.length === 0) && (
                  <Table.Tr>
                    <Table.Td colSpan={4}>
                      <Text c="dimmed" ta="center" py="md">
                        No workflows loaded.
                      </Text>
                    </Table.Td>
                  </Table.Tr>
                )}
              </Table.Tbody>
            </Table>
          </Table.ScrollContainer>
        </Card>
      )}
    </>
  );
}

// ---------------------------------------------------------------------------
// DAG Detail View (?id=... param present)
// ---------------------------------------------------------------------------
function DagDetailsContent({ id }: { id: string }) {
  const [dag, setDag] = useState<Dag | null>(null);
  const [runs, setRuns] = useState<Run[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [dagYAML, setDagYAML] = useState<string | null>();
  const [tab, setTab] = useState<string | null>("graph");
  const [overlay, setOverlay] = useState<{ runID: string; tasks: ExecutionRuntimeTask[] }>();
  const [latestRun, setLatestRun] = useState<Run>();

  const [page, setPage] = useState(1);
  const [statusFilter, setStatusFilter] = useState<string | null>("all");
  const [triggerFilter, setTriggerFilter] = useState<string | null>("all");
  const [totalRuns, setTotalRuns] = useState(0);
  const limit = 10;

  // Responsive graph height based on task count
  const graphHeight = Math.max(400, Math.min(800, (dag?.Tasks?.length || 5) * 100));

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;

    async function loadWorkflow() {
      try {
        const response = await apiFetch("/api/dags", { signal });
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        const workflows = await response.json();
        if (signal.aborted) return;
        const workflow = Array.isArray(workflows)
          ? workflows.find((candidate: Dag) => candidate.ID === id)
          : undefined;
        if (workflow) setDag(workflow);
        else setError(`Workflow ${id} was not found.`);
      } catch {
        if (!signal.aborted) setError("Could not load this workflow.");
      } finally {
        if (!signal.aborted) setLoading(false);
      }
    }
    void loadWorkflow();
    return () => controller.abort();
  }, [id]);

  useEffect(() => {
    if (tab !== "definition" || dagYAML !== undefined) return;
    const controller = new AbortController();
    const { signal } = controller;

    async function loadYAML() {
      try {
        const response = await apiFetch(`${dagAPI(id)}/yaml`, { signal });
        const source = response.ok ? await response.text() : null;
        if (!signal.aborted) setDagYAML(source);
      } catch {
        if (!signal.aborted) setDagYAML(null);
      }
    }
    void loadYAML();
    return () => controller.abort();
  }, [id, tab, dagYAML]);

  const runsURL = runsAPI({ page, limit, dagFilter: id, statusFilter, triggerFilter });
  const unfiltered = page === 1 && statusFilter === "all" && triggerFilter === "all";
  const refreshRuns = useVisibilityPoll({
    enabled: dag !== null,
    requestKey: runsURL,
    intervalMs: 5000,
    onPoll: async (signal) => {
      async function loadRuns(url: string) {
        const response = await apiFetch(url, { signal });
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        const result = await response.json();
        return {
          runs: (Array.isArray(result.data) ? result.data : []) as Run[],
          total: result.total ?? 0,
        };
      }

      try {
        const pageRequest = loadRuns(runsURL);
        const latestRequest = unfiltered
          ? pageRequest
          : loadRuns(runsAPI({ page: 1, limit: 1, dagFilter: id }));
        const [history, latest] = await Promise.all([pageRequest, latestRequest]);
        if (signal.aborted) return;
        const newest = latest.runs[0];
        setRuns(history.runs);
        setTotalRuns(history.total);
        setLatestRun(newest);
        if (!newest) return;

        const inspection = await fetchRunInspection(newest.ID, apiFetch, signal);
        if (signal.aborted) return;
        setOverlay({
          runID: newest.ID,
          tasks: inspectionCurrentTasks(inspection).map((task) => ({
            ID: task.current_attempt.id,
            TaskID: task.id,
            Status: task.current_attempt.status,
            InspectionKind: task.kind,
            ParentID: task.parent_id,
          })),
        });
      } catch (error) {
        if (!signal.aborted) console.error("Could not refresh workflow activity", error);
      }
    },
  });

  return (
    <>
      <PageHeader
        title={id}
        showBack
        backTo="/dags/"
        badge={
          <Group gap="xs">
            {dag && (
              <Badge variant="light" color="blue" size="lg">
                {dag.Schedule}
              </Badge>
            )}
            {latestRun?.Status === "running" && (
              <Badge
                variant="filled"
                color="red"
                size="lg"
                style={{
                  animation: "pulseRedAlert 2s infinite",
                  fontWeight: 800,
                  letterSpacing: "1px",
                }}
              >
                LIVE TELEMETRY
              </Badge>
            )}
          </Group>
        }
        subtitle={dag?.Description}
        actions={dag ? <TriggerWorkflowButton id={id} /> : undefined}
      />

      {error ? (
        <Alert variant="light" color="red" title="Workflow Unavailable" icon={<IconAlertCircle />}>
          {error}
        </Alert>
      ) : loading ? (
        <Skeleton height={400} />
      ) : (
        <Grid gutter="xl">
          <Grid.Col span={{ base: 12, lg: 7 }}>
            <Title order={4} mb="md" c="dimmed">
              Execution History
            </Title>
            <RunsTable
              runs={runs}
              loading={loading}
              totalRuns={totalRuns}
              limit={limit}
              page={page}
              onPageChange={setPage}
              statusFilter={statusFilter}
              onStatusFilterChange={setStatusFilter}
              triggerFilter={triggerFilter}
              onTriggerFilterChange={setTriggerFilter}
              onRunKilled={refreshRuns}
            />
          </Grid.Col>
          <Grid.Col span={{ base: 12, lg: 5 }}>
            <Tabs value={tab} onChange={setTab} variant="outline">
              <Tabs.List mb="md">
                <Tabs.Tab value="graph">Workflow Graph</Tabs.Tab>
                <Tabs.Tab value="definition">Definition</Tabs.Tab>
              </Tabs.List>
              <Tabs.Panel value="graph">
                {dag && (
                  <DagGraph
                    definitions={dag.Tasks ?? []}
                    runtimeTasks={overlay && overlay.runID === latestRun?.ID ? overlay.tasks : []}
                    height={graphHeight}
                  />
                )}
              </Tabs.Panel>
              <Tabs.Panel value="definition">
                <Card p="0" style={{ height: `${graphHeight}px`, overflow: "hidden" }}>
                  <ScrollArea h={`${graphHeight}px`}>
                    {dagYAML ? (
                      <YamlSource source={dagYAML} />
                    ) : (
                      <Text c="dimmed" size="sm" p="md">
                        {dagYAML === undefined
                          ? "Loading definition…"
                          : "YAML source not available."}
                      </Text>
                    )}
                  </ScrollArea>
                </Card>
              </Tabs.Panel>
            </Tabs>
          </Grid.Col>
        </Grid>
      )}
    </>
  );
}

// ---------------------------------------------------------------------------
// Root export: switch between list and detail based on ?id param
// ---------------------------------------------------------------------------
function DagsPageContent() {
  const searchParams = useSearchParams();
  const id = searchParams.get("id");
  return id ? <DagDetailsContent key={id} id={id} /> : <DagListContent />;
}

export default function DagDetails() {
  return (
    <Suspense fallback={<Skeleton height={400} />}>
      <DagsPageContent />
    </Suspense>
  );
}
