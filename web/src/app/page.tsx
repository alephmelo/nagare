"use client";

import { useState } from "react";
import { useVisibilityPoll } from "../lib/useVisibilityPoll";
import {
  Title,
  Card,
  Table,
  Badge,
  Text,
  Group,
  Button,
  Skeleton,
  ActionIcon,
  Tooltip,
  Alert,
  List,
  SimpleGrid,
  Collapse,
  Divider,
  ThemeIcon,
  Progress,
} from "@mantine/core";
import {
  IconRefresh,
  IconAlertTriangle,
  IconActivity,
  IconAlertCircle,
  IconTimelineEvent,
  IconSitemap,
  IconChevronDown,
  IconChevronUp,
} from "@tabler/icons-react";
import Link from "next/link";
import { dagHref, runsAPI } from "../lib/routes";
import { WorkflowRowActions } from "../components/blocks/WorkflowActions";
import { apiFetch } from "../lib/apiFetch";
import { PageHeader } from "../components/ui/PageHeader";
import { EmptyState } from "../components/ui/EmptyState";
import { RunsTable } from "../components/blocks/RunsTable";
import type { Dag, Run } from "../lib/workflows";

interface SystemStats {
  active_runs: number;
  failed_runs_24h: number;
  total_runs: number;
  loaded_dags: number;
}

function StatCard({
  label,
  value,
  icon,
  color,
  alert,
}: {
  label: string;
  value: number;
  icon: React.ReactNode;
  color: string;
  alert?: boolean;
}) {
  return (
    <Card
      shadow="sm"
      padding="lg"
      radius="md"
      withBorder
      style={
        alert
          ? {
              borderLeft: `3px solid var(--mantine-color-${color}-filled)`,
            }
          : undefined
      }
    >
      <Group justify="space-between" align="flex-start" mb="sm">
        <Text c="dimmed" size="xs" tt="uppercase" fw={700} style={{ letterSpacing: "1px" }}>
          {label}
        </Text>
        <ThemeIcon variant="light" color={color} size="md" radius="xl">
          {icon}
        </ThemeIcon>
      </Group>
      <Text fw={800} size="xl" style={{ fontSize: "2rem" }}>
        {value}
      </Text>
    </Card>
  );
}

export default function Dashboard() {
  const [runs, setRuns] = useState<Run[]>([]);
  const [dags, setDags] = useState<Dag[]>([]);
  const [dagErrors, setDagErrors] = useState<Record<string, string>>({});
  const [stats, setStats] = useState<SystemStats | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [showErrors, setShowErrors] = useState(false);

  const [page, setPage] = useState(1);
  const [dagFilter, setDagFilter] = useState<string | null>(null);
  const [statusFilter, setStatusFilter] = useState<string | null>(null);
  const [triggerFilter, setTriggerFilter] = useState<string | null>(null);
  const [totalRuns, setTotalRuns] = useState(0);
  const limit = 10;

  const url = runsAPI({ page, limit, dagFilter, statusFilter, triggerFilter });
  const refresh = useVisibilityPoll({
    intervalMs: 5000,
    requestKey: url,
    onPoll: async (signal) => {
      if (!loading) setRefreshing(true);
      try {
        const [runsRes, dagsRes, errorsRes, statsRes] = await Promise.all([
          apiFetch(url, { signal }),
          apiFetch("/api/dags", { signal }),
          apiFetch("/api/dags/errors", { signal }),
          apiFetch("/api/stats", { signal }),
        ]);
        const [runPage, workflows, errors, stats] = await Promise.all([
          runsRes.ok ? runsRes.json() : undefined,
          dagsRes.ok ? dagsRes.json() : undefined,
          errorsRes.ok ? errorsRes.json() : undefined,
          statsRes.ok ? statsRes.json() : undefined,
        ]);
        if (signal.aborted) return;
        if (runPage) {
          setRuns(Array.isArray(runPage.data) ? runPage.data : []);
          setTotalRuns(runPage.total ?? 0);
        }
        if (dagsRes.ok) setDags(Array.isArray(workflows) ? workflows : []);
        if (errorsRes.ok) setDagErrors(errors ?? {});
        if (stats) setStats(stats);
      } catch (error) {
        if (!signal.aborted) console.error("Failed to fetch data", error);
      } finally {
        if (!signal.aborted) {
          setLoading(false);
          setRefreshing(false);
        }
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
        title="Dashboard"
        actions={
          <Button leftSection={<IconRefresh size={16} />} variant="light" onClick={refresh}>
            Refresh
          </Button>
        }
      />

      {/* Subtle refetch indicator — absolute so it never shifts layout */}
      {refreshing && (
        <Progress
          value={100}
          size={2}
          color="blue"
          animated
          style={{ position: "absolute", top: 0, left: 0, right: 0, opacity: 0.5, zIndex: 10 }}
        />
      )}

      {Object.keys(dagErrors).length > 0 && (
        <Alert
          variant="light"
          color="red"
          title={
            <Group justify="space-between">
              <Group gap="xs">
                <IconAlertCircle size={20} />
                <Text fw={700}>DAG Validation Errors ({Object.keys(dagErrors).length})</Text>
              </Group>
              <ActionIcon
                variant="transparent"
                color="red"
                onClick={() => setShowErrors((p) => !p)}
              >
                {showErrors ? <IconChevronUp size={16} /> : <IconChevronDown size={16} />}
              </ActionIcon>
            </Group>
          }
          mb="xl"
          p="md"
        >
          <Collapse in={showErrors}>
            <Text size="sm" mb="xs" mt="xs">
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
          </Collapse>
        </Alert>
      )}

      {stats && (
        <SimpleGrid cols={{ base: 1, sm: 2, lg: 4 }} spacing="md" mb="xl">
          <StatCard
            label="Active Runs"
            value={stats.active_runs}
            icon={<IconActivity size={18} />}
            color="blue"
          />
          <StatCard
            label="Failed Runs (24h)"
            value={stats.failed_runs_24h}
            icon={<IconAlertTriangle size={18} />}
            color="red"
            alert={stats.failed_runs_24h > 0}
          />
          <StatCard
            label="Total Operations"
            value={stats.total_runs}
            icon={<IconTimelineEvent size={18} />}
            color="teal"
          />
          <StatCard
            label="Loaded DAGs"
            value={stats.loaded_dags}
            icon={<IconSitemap size={18} />}
            color="violet"
          />
        </SimpleGrid>
      )}

      <Divider mb="xl" opacity={0.5} />

      <Title order={4} mb="md" c="dimmed">
        Loaded Workflows
      </Title>
      {loading && dags.length === 0 ? (
        <Skeleton height={200} mb="xl" radius="md" />
      ) : !dags || dags.length === 0 ? (
        <Card padding="md" mb="xl" shadow="sm" radius="md" withBorder>
          <EmptyState
            title="No Workflows Loaded"
            description="Your workflow orchestrator is empty. Place a new DAG definition in your server to get started."
          />
        </Card>
      ) : (
        <Card padding="0" mb="xl" shadow="sm" radius="md" withBorder style={{ overflow: "hidden" }}>
          <Table.ScrollContainer minWidth={600}>
            <Table verticalSpacing="sm" horizontalSpacing="md" striped highlightOnHover>
              <Table.Thead>
                <Table.Tr>
                  <Table.Th
                    style={{ borderBottom: "2px solid var(--mantine-color-default-border)" }}
                  >
                    <Text
                      size="xs"
                      fw={600}
                      tt="uppercase"
                      c="dimmed"
                      style={{ letterSpacing: "1px" }}
                    >
                      Workflow
                    </Text>
                  </Table.Th>
                  <Table.Th
                    style={{ borderBottom: "2px solid var(--mantine-color-default-border)" }}
                  >
                    <Text
                      size="xs"
                      fw={600}
                      tt="uppercase"
                      c="dimmed"
                      style={{ letterSpacing: "1px" }}
                    >
                      Schedule
                    </Text>
                  </Table.Th>
                  <Table.Th
                    style={{
                      borderBottom: "2px solid var(--mantine-color-default-border)",
                      width: "110px",
                      textAlign: "right",
                    }}
                  >
                    <Text
                      size="xs"
                      fw={600}
                      tt="uppercase"
                      c="dimmed"
                      style={{ letterSpacing: "1px" }}
                    >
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
                    style={{
                      opacity: dag.Paused ? 0.6 : 1,
                    }}
                  >
                    <Table.Td>
                      <Text component={Link} href={dagHref(dag.ID)} fw={600} size="sm">
                        {dag.ID}
                      </Text>
                      <Tooltip
                        label={dag.Description}
                        openDelay={600}
                        position="bottom-start"
                        multiline
                        w={300}
                      >
                        <Text
                          size="xs"
                          c="dimmed"
                          mt={2}
                          style={{
                            maxWidth: "400px",
                            whiteSpace: "nowrap",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                          }}
                        >
                          {dag.Description}
                        </Text>
                      </Tooltip>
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
                    <Table.Td align="right">
                      <WorkflowRowActions dag={dag} onPaused={onPaused} />
                    </Table.Td>
                  </Table.Tr>
                ))}
              </Table.Tbody>
            </Table>
          </Table.ScrollContainer>
        </Card>
      )}

      <Title order={4} mb="md" c="dimmed">
        Recent Runs
      </Title>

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
        onRunKilled={refresh}
      />
    </>
  );
}
