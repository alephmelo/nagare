import { Table, Group, Text, Badge, ActionIcon, Tooltip, Pagination, Card } from "@mantine/core";
import { IconPlayerStop } from "@tabler/icons-react";
import Link from "next/link";
import { formatElapsed } from "../../lib/format";
import { runAPI, runHref } from "../../lib/routes";
import { StatusBadge } from "../ui/StatusBadge";
import { TriggerBadge, triggerOptions } from "../ui/TriggerBadge";
import { TableColumnFilter } from "../ui/TableColumnFilter";
import { EmptyState } from "../ui/EmptyState";
import { apiFetch } from "../../lib/apiFetch";
import { notifications } from "@mantine/notifications";

import type { Dag, Run } from "../../lib/workflows";

interface RunsTableProps {
  runs: Run[];
  loading?: boolean;
  dags?: Pick<Dag, "ID">[]; // Empty if DAG filtering should be disabled/hidden

  totalRuns: number;
  limit: number;
  page: number;
  onPageChange: (p: number) => void;

  dagFilter?: string | null;
  onDagFilterChange?: (val: string) => void;
  statusFilter: string | null;
  onStatusFilterChange: (val: string) => void;
  triggerFilter: string | null;
  onTriggerFilterChange: (val: string) => void;

  onRunKilled?: () => void;
}

export function RunsTable({
  runs,
  loading,
  dags,
  totalRuns,
  limit,
  page,
  onPageChange,
  dagFilter,
  onDagFilterChange,
  statusFilter,
  onStatusFilterChange,
  triggerFilter,
  onTriggerFilterChange,
  onRunKilled,
}: RunsTableProps) {
  const showDagColumn = dags !== undefined && onDagFilterChange !== undefined;

  const handleKillRun = async (e: React.MouseEvent, runID: string) => {
    e.stopPropagation();
    try {
      const res = await apiFetch(`${runAPI(runID)}/kill`, { method: "POST" });
      if (res.ok) {
        notifications.show({
          title: "Run Terminated",
          message: `Termination signal sent to run ${runID}.`,
          color: "orange",
        });
        onRunKilled?.();
      } else {
        throw new Error(`Request failed (${res.status})`);
      }
    } catch {
      notifications.show({
        title: "Termination Failed",
        message: `Could not terminate run ${runID}.`,
        color: "red",
      });
    }
  };

  return (
    <Card padding="0" shadow="sm" radius="md" withBorder>
      <Table.ScrollContainer minWidth={800}>
        <Table verticalSpacing="md" horizontalSpacing="md" striped highlightOnHover>
          <Table.Thead>
            <Table.Tr>
              <Table.Th
                style={{
                  borderBottom: "2px solid var(--mantine-color-default-border)",
                  height: "45px",
                }}
              >
                <Text size="xs" fw={600} tt="uppercase" c="dimmed" style={{ letterSpacing: "1px" }}>
                  Run ID
                </Text>
              </Table.Th>
              {showDagColumn && (
                <Table.Th
                  style={{
                    borderBottom: "2px solid var(--mantine-color-default-border)",
                    height: "45px",
                  }}
                >
                  <TableColumnFilter
                    label="DAG"
                    menuLabel="Filter by DAG"
                    value={dagFilter || "all"}
                    onChange={(val) => {
                      onDagFilterChange(val);
                      onPageChange(1);
                    }}
                    options={[
                      { value: "all", label: "All DAGs" },
                      ...dags.map((d) => ({ value: d.ID, label: d.ID })),
                    ]}
                    width={200}
                  />
                </Table.Th>
              )}
              <Table.Th
                style={{
                  borderBottom: "2px solid var(--mantine-color-default-border)",
                  height: "45px",
                }}
              >
                <TableColumnFilter
                  label="Status"
                  menuLabel="Filter by Status"
                  value={statusFilter || "all"}
                  onChange={(val) => {
                    onStatusFilterChange(val);
                    onPageChange(1);
                  }}
                  options={[
                    { value: "all", label: "All Statuses" },
                    { value: "success", label: "Success" },
                    { value: "failed", label: "Failed" },
                    { value: "cancelled", label: "Cancelled" },
                    { value: "running", label: "Running" },
                  ]}
                />
              </Table.Th>
              <Table.Th
                style={{
                  borderBottom: "2px solid var(--mantine-color-default-border)",
                  height: "45px",
                }}
              >
                <Text size="xs" fw={600} tt="uppercase" c="dimmed" style={{ letterSpacing: "1px" }}>
                  Execution Date
                </Text>
              </Table.Th>
              <Table.Th
                style={{
                  borderBottom: "2px solid var(--mantine-color-default-border)",
                  height: "45px",
                }}
              >
                <TableColumnFilter
                  label="Trigger"
                  menuLabel="Filter by Trigger"
                  value={triggerFilter || "all"}
                  onChange={(val) => {
                    onTriggerFilterChange(val);
                    onPageChange(1);
                  }}
                  options={[{ value: "all", label: "All Triggers" }, ...triggerOptions]}
                />
              </Table.Th>
              <Table.Th
                style={{
                  borderBottom: "2px solid var(--mantine-color-default-border)",
                  height: "45px",
                }}
              >
                <Text size="xs" fw={600} tt="uppercase" c="dimmed" style={{ letterSpacing: "1px" }}>
                  Elapsed Time
                </Text>
              </Table.Th>
              <Table.Th
                style={{
                  borderBottom: "2px solid var(--mantine-color-default-border)",
                  height: "45px",
                }}
              >
                <Text size="xs" fw={600} tt="uppercase" c="dimmed" style={{ letterSpacing: "1px" }}>
                  Actions
                </Text>
              </Table.Th>
            </Table.Tr>
          </Table.Thead>

          <Table.Tbody>
            {runs.map((run) => (
              <Table.Tr key={run.ID} className="row-hover">
                <Table.Td>
                  <Text component={Link} href={runHref(run.ID)} size="sm" fw={500}>
                    {run.ID}
                  </Text>
                </Table.Td>
                {showDagColumn && (
                  <Table.Td>
                    <Badge variant="outline" color="gray">
                      {run.DAGID}
                    </Badge>
                  </Table.Td>
                )}
                <Table.Td>
                  <StatusBadge status={run.Status} />
                </Table.Td>
                <Table.Td>
                  <Text size="sm">{new Date(run.ExecDate).toLocaleString()}</Text>
                </Table.Td>
                <Table.Td>
                  <TriggerBadge trigger={run.TriggerType} />
                </Table.Td>
                <Table.Td>
                  <Text size="sm" c="dimmed">
                    {run.CompletedAt
                      ? formatElapsed(
                          (Date.parse(run.CompletedAt) - Date.parse(run.CreatedAt)) / 1000
                        )
                      : run.Status === "running"
                        ? formatElapsed((Date.now() - Date.parse(run.CreatedAt)) / 1000)
                        : "—"}
                  </Text>
                </Table.Td>
                <Table.Td>
                  {run.Status === "running" && (
                    <Tooltip label="Kill Run">
                      <ActionIcon
                        aria-label={`Kill run ${run.ID}`}
                        variant="light"
                        color="red"
                        onClick={(e) => handleKillRun(e, run.ID)}
                        size="sm"
                      >
                        <IconPlayerStop size={14} />
                      </ActionIcon>
                    </Tooltip>
                  )}
                </Table.Td>
              </Table.Tr>
            ))}
          </Table.Tbody>
        </Table>

        {(!runs || runs.length === 0) && !loading && (
          <EmptyState
            title="No runs found"
            description="Adjust your filters or trigger a new workflow run."
          />
        )}
      </Table.ScrollContainer>

      {totalRuns > limit && (
        <Group
          justify="center"
          p="md"
          style={{ borderTop: "1px solid var(--mantine-color-default-border)" }}
        >
          <Pagination
            total={Math.ceil(totalRuns / limit)}
            value={page}
            onChange={onPageChange}
            color="blue"
            withEdges
          />
        </Group>
      )}
    </Card>
  );
}
