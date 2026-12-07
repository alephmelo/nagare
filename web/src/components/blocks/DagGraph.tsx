"use client";

import { useMemo } from "react";
import { Badge, Card, Group, Text, Tooltip } from "@mantine/core";
import {
  ReactFlow,
  Controls,
  Background,
  Position,
  MarkerType,
  Handle,
  type Node,
  type Edge,
} from "@xyflow/react";
import { useStableTopologyLayout } from "../executionTopologyLayout";
import { getStatusColor } from "../ui/StatusBadge";
import { projectExecutionTopology, type ExecutionRuntimeTask } from "../../lib/executionTopology";
import type { TaskDef } from "../../lib/workflows";

const nodeWidth = 280;
const nodeHeight = 60;

// Custom node with tooltip
function DagNodeComponent({
  data,
}: {
  data: { label: string; taskType?: string; command?: string; status?: string };
}) {
  return (
    <Tooltip
      label={
        <div>
          <Text size="xs" fw={600}>
            {data.label}
          </Text>
          {data.taskType && (
            <Text size="xs" c="dimmed">
              Type: {data.taskType}
            </Text>
          )}
          {data.command && (
            <Text size="xs" c="dimmed" lineClamp={2}>
              Cmd: {data.command}
            </Text>
          )}
          {data.status && (
            <Text size="xs" c="dimmed">
              Status: {data.status}
            </Text>
          )}
        </div>
      }
      multiline
      w={250}
      position="top"
      openDelay={300}
    >
      <div style={{ width: "100%", textAlign: "center", padding: "10px 15px" }}>
        <Handle
          type="target"
          position={Position.Top}
          style={{ visibility: "hidden", pointerEvents: "none" }}
        />
        {data.label}
        <Handle
          type="source"
          position={Position.Bottom}
          style={{ visibility: "hidden", pointerEvents: "none" }}
        />
      </div>
    </Tooltip>
  );
}

const nodeTypes = { dagNode: DagNodeComponent };

export function DagGraph({
  definitions,
  runtimeTasks,
  height,
}: {
  definitions: TaskDef[];
  runtimeTasks: ExecutionRuntimeTask[];
  height: number;
}) {
  const topology = useMemo(
    () => projectExecutionTopology(definitions, runtimeTasks),
    [definitions, runtimeTasks]
  );

  const projected = useMemo(() => {
    const definitionByID = new Map(definitions.map((task) => [task.ID, task]));
    const projectedNodes: Node[] = topology.nodes.map((node) => {
      const task = node.definitionId ? definitionByID.get(node.definitionId) : undefined;
      const status = node.status;
      const borderColor = status
        ? `var(--mantine-color-${getStatusColor(status)}-filled)`
        : "var(--mantine-color-blue-filled)";
      let background = "var(--node-bg)";
      let animation = "none";
      if (status === "success") {
        background = "rgba(43, 138, 62, 0.1)";
      } else if (status === "failed") {
        background = "rgba(224, 49, 49, 0.08)";
      } else if (status === "running") animation = "pulseBlue 2s infinite";
      return {
        id: node.id,
        type: "dagNode",
        data: { label: node.id, taskType: task?.Type, command: task?.Command, status },
        position: { x: 0, y: 0 },
        style: {
          background,
          color: "var(--node-text)",
          border: `1px solid ${borderColor}`,
          borderRadius: "8px",
          fontSize: "12px",
          fontWeight: 600,
          fontFamily: "var(--mantine-font-family)",
          width: nodeWidth,
          wordBreak: "break-word" as const,
          whiteSpace: "pre-wrap" as const,
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          textAlign: "center" as const,
          animation,
          transition: "all 0.3s ease",
        },
      };
    });
    const statusByID = new Map(topology.nodes.map((node) => [node.id, node.status]));
    const projectedEdges: Edge[] = topology.edges.map((edge) => {
      const status = statusByID.get(edge.source);
      const color =
        status === "success"
          ? "var(--mantine-color-green-filled)"
          : status === "failed"
            ? "var(--mantine-color-red-filled)"
            : status
              ? "var(--mantine-color-gray-6)"
              : "var(--mantine-color-blue-filled)";
      return {
        ...edge,
        animated: status === "running",
        style: { stroke: color, transition: "stroke 0.3s ease" },
        markerEnd: { type: MarkerType.ArrowClosed, width: 20, height: 20, color },
      };
    });
    return { nodes: projectedNodes, edges: projectedEdges };
  }, [definitions, topology]);
  const flow = useStableTopologyLayout(projected, topology.stages, nodeWidth, nodeHeight);
  return (
    <Card style={{ height: `${height}px`, position: "relative" }} p="0">
      <ReactFlow {...flow} nodeTypes={nodeTypes} fitView attributionPosition="bottom-right">
        <Background color="var(--graph-grid)" gap={16} />
        <Controls />
      </ReactFlow>
      {/* Graph Legend */}
      <Group
        gap={4}
        style={{
          position: "absolute",
          top: 6,
          left: 6,
          zIndex: 5,
          backgroundColor: "var(--panel-bg)",
          border: "1px solid var(--mantine-color-default-border)",
          borderRadius: "var(--mantine-radius-sm)",
          padding: "3px 8px",
          opacity: 0.85,
        }}
      >
        <Text size="10px" fw={600} c="dimmed">
          Legend
        </Text>
        <Badge size="xs" color="blue" variant="light" style={{ fontSize: 9 }}>
          Default
        </Badge>
        <Badge size="xs" color="green" variant="light" style={{ fontSize: 9 }}>
          Success
        </Badge>
        <Badge size="xs" color="red" variant="light" style={{ fontSize: 9 }}>
          Failed
        </Badge>
        <Badge size="xs" color="blue" variant="filled" style={{ fontSize: 9 }}>
          Running
        </Badge>
        <Badge size="xs" color="gray" variant="light" style={{ fontSize: 9 }}>
          Pending
        </Badge>
      </Group>
    </Card>
  );
}
