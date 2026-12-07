"use client";

import { useState } from "react";
import {
  ActionIcon,
  Badge,
  Box,
  Card,
  Collapse,
  Divider,
  Group,
  Tabs,
  Text,
  Tooltip,
} from "@mantine/core";
import {
  IconChevronDown,
  IconChevronRight,
  IconPlayerPlay,
  IconPlayerStop,
} from "@tabler/icons-react";
import { formatDurationMs } from "../../lib/format";
import {
  inspectionAttemptDuration,
  inspectionAttemptLabel,
  type InspectionCurrentTask,
} from "../../lib/runInspection";
import { StatusIcon } from "../ui/StatusIcon";
import { getStatusColor, getStatusLabel } from "../ui/StatusBadge";
import { AttemptLogPanel } from "./AttemptLogPanel";

export function TaskRow({
  task,
  runID,
  expanded,
  onToggleExpand,
  onRetry,
  onKill,
  taskRef,
  borderless,
}: {
  task: InspectionCurrentTask;
  runID: string;
  expanded: boolean;
  onToggleExpand: () => void;
  onRetry: (taskID: string) => void;
  onKill: (taskID: string) => void;
  taskRef?: React.Ref<HTMLDivElement>;
  borderless?: boolean;
}) {
  const current = task.current_attempt;
  const metrics = current.metrics;
  const durationMs = inspectionAttemptDuration(current);
  const attempts = task.attempts;
  const hasMultipleAttempts = attempts.length > 1;
  const [selection, setSelection] = useState<{ currentID: string; selectedID: string }>();
  const selectedID =
    selection?.currentID === current.id && attempts.some((a) => a.id === selection.selectedID)
      ? selection.selectedID
      : current.id;
  const isExpandable = current.status !== "pending" || !!current.command || hasMultipleAttempts;

  const handleExpand = () => {
    if (isExpandable) {
      onToggleExpand();
    }
  };

  return (
    <Card
      ref={taskRef}
      padding="0"
      mb={borderless ? 0 : "xs"}
      shadow={borderless ? "0" : undefined}
      style={{
        border: borderless
          ? "none"
          : current.status === "failed"
            ? "1px solid var(--mantine-color-red-3)"
            : current.status === "up_for_retry"
              ? "1px solid var(--mantine-color-orange-3)"
              : "1px solid var(--mantine-color-default-border)",
      }}
    >
      <Group
        px="md"
        py="sm"
        justify="space-between"
        style={{ cursor: isExpandable ? "pointer" : "default" }}
        onClick={handleExpand}
      >
        <Group gap="sm">
          <StatusIcon status={current.status} />
          <div>
            <Group gap="xs">
              <Text fw={600} size="sm">
                {task.id}
              </Text>
              {hasMultipleAttempts && (
                <Badge size="xs" variant="dot" color="orange">
                  {inspectionAttemptLabel(current)}
                </Badge>
              )}
              {durationMs !== null && durationMs > 0 && (
                <Badge size="xs" variant="outline" color="gray">
                  {formatDurationMs(durationMs)}
                </Badge>
              )}
              {metrics && metrics.peak_memory_bytes > 0 && (
                <Badge size="xs" variant="outline" color="blue">
                  {metrics.peak_memory_bytes >= 1024 * 1024 * 1024
                    ? `${(metrics.peak_memory_bytes / (1024 * 1024 * 1024)).toFixed(1)} GB`
                    : metrics.peak_memory_bytes >= 1024 * 1024
                      ? `${(metrics.peak_memory_bytes / (1024 * 1024)).toFixed(1)} MB`
                      : `${(metrics.peak_memory_bytes / 1024).toFixed(0)} KB`}
                </Badge>
              )}
              {metrics && metrics.exit_code !== undefined && current.status !== "running" && (
                <Badge
                  size="xs"
                  variant="outline"
                  color={metrics.exit_code === 0 ? "green" : "red"}
                >
                  exit {metrics.exit_code}
                </Badge>
              )}
              {metrics && (metrics.cpu_user_ms > 0 || metrics.cpu_system_ms > 0) && (
                <Badge size="xs" variant="outline" color="violet">
                  CPU {((metrics.cpu_user_ms + metrics.cpu_system_ms) / 1000).toFixed(1)}s
                </Badge>
              )}
            </Group>
            <Text size="xs" c="dimmed">
              Last Updated {new Date(current.updated_at).toLocaleTimeString()}
            </Text>
            {current.status === "waiting" && current.wait && (
              <Text size="xs" c="dimmed">
                Waiting for {current.wait.source}/{current.wait.kind} ·{" "}
                {current.wait.correlation_key}
                {" · Expires "}
                {new Date(current.wait.expires_at).toLocaleString()}
              </Text>
            )}
            {current.item_value !== null && (
              <Text size="xs" c="dimmed" lineClamp={1}>
                Item: {current.item_value}
              </Text>
            )}
          </div>
        </Group>
        <Group gap="sm">
          <Badge color={getStatusColor(current.status)} variant="light" radius="xl" size="sm">
            {getStatusLabel(current.status)}
          </Badge>
          {(current.status === "success" ||
            current.status === "failed" ||
            current.status === "cancelled" ||
            current.status === "skipped") && (
            <Tooltip label="Retry Task">
              <ActionIcon
                aria-label={`Retry ${task.id}`}
                variant="light"
                color="blue"
                size="sm"
                onClick={(e) => {
                  e.stopPropagation();
                  onRetry(task.id);
                }}
              >
                <IconPlayerPlay size={12} />
              </ActionIcon>
            </Tooltip>
          )}
          {current.status === "running" && (
            <Tooltip label="Kill Task">
              <ActionIcon
                aria-label={`Kill ${task.id}`}
                variant="light"
                color="red"
                size="sm"
                onClick={(e) => {
                  e.stopPropagation();
                  onKill(task.id);
                }}
              >
                <IconPlayerStop size={12} />
              </ActionIcon>
            </Tooltip>
          )}
          {isExpandable && (
            <ActionIcon
              aria-label={`${expanded ? "Collapse" : "Expand"} ${task.id}`}
              aria-expanded={expanded}
              variant="transparent"
              size="sm"
              color="dimmed"
              onClick={(event) => {
                event.stopPropagation();
                handleExpand();
              }}
            >
              {expanded ? <IconChevronDown size={16} /> : <IconChevronRight size={16} />}
            </ActionIcon>
          )}
        </Group>
      </Group>

      <Collapse in={expanded}>
        <Divider />
        {expanded &&
          (hasMultipleAttempts ? (
            <Tabs
              value={selectedID}
              onChange={(selectedID) => {
                if (selectedID) setSelection({ currentID: current.id, selectedID });
              }}
              keepMounted={false}
              style={{ backgroundColor: "var(--log-bg)" }}
            >
              <Tabs.List px="md" pt="xs" aria-label="Task attempts">
                {attempts.map((attempt) => (
                  <Tabs.Tab
                    key={attempt.id}
                    value={attempt.id}
                    leftSection={<StatusIcon status={attempt.status} />}
                  >
                    <Text size="xs" fw={600}>
                      {inspectionAttemptLabel(attempt)}
                    </Text>
                  </Tabs.Tab>
                ))}
              </Tabs.List>
              {attempts.map((attempt) => (
                <Tabs.Panel key={attempt.id} value={attempt.id} p="md">
                  <AttemptLogPanel attempt={attempt} runID={runID} showDetails />
                </Tabs.Panel>
              ))}
            </Tabs>
          ) : (
            <Box p="md" style={{ backgroundColor: "var(--log-bg)" }}>
              <AttemptLogPanel key={current.id} attempt={current} runID={runID} />
            </Box>
          ))}
      </Collapse>
    </Card>
  );
}
