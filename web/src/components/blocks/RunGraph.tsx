"use client";

import { useMemo } from "react";
import { Card, Text } from "@mantine/core";
import {
  ReactFlow,
  Background,
  Position,
  MarkerType,
  Handle,
  type Node,
  type Edge,
} from "@xyflow/react";
import { useStableTopologyLayout } from "../executionTopologyLayout";
import { inspectionAttemptDuration, type InspectionTopology } from "../../lib/runInspection";
import { formatDurationMs } from "../../lib/format";
import { getStatusColor } from "../ui/StatusBadge";
import { StatusIcon } from "../ui/StatusIcon";

const RUN_NODE_W = 200;
const RUN_NODE_H = 44;

function RunNodeComponent({
  data,
}: {
  data: { label: string; status: string; duration?: number };
}) {
  const borderColor = `var(--mantine-color-${getStatusColor(data.status)}-filled)`;
  return (
    <div
      style={{
        background: "var(--node-bg)",
        color: "var(--node-text)",
        border: `2px solid ${borderColor}`,
        borderRadius: 8,
        padding: "6px 12px",
        fontSize: 12,
        fontWeight: 600,
        display: "flex",
        alignItems: "center",
        gap: 6,
        width: "100%",
        minWidth: 0,
      }}
    >
      <Handle
        type="target"
        position={Position.Top}
        style={{ visibility: "hidden", pointerEvents: "none" }}
      />
      <StatusIcon status={data.status} />
      <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", flex: 1 }}>
        {data.label}
      </span>
      {data.duration != null && data.duration > 0 && (
        <span style={{ fontSize: 10, opacity: 0.6, flexShrink: 0 }}>
          {formatDurationMs(data.duration)}
        </span>
      )}
      <Handle
        type="source"
        position={Position.Bottom}
        style={{ visibility: "hidden", pointerEvents: "none" }}
      />
    </div>
  );
}

const runNodeTypes = { runNode: RunNodeComponent };

export function RunGraph({
  topology,
  height,
  onTaskClick,
}: {
  topology: InspectionTopology;
  height: number;
  onTaskClick: (taskID: string) => void;
}) {
  const projected = useMemo(() => {
    const nodes: Node[] = topology.nodes.map((node) => ({
      id: node.id,
      type: "runNode",
      data: {
        label: node.id,
        status: node.status ?? "pending",
        duration: node.runtimeTask
          ? inspectionAttemptDuration(node.runtimeTask.logicalTask.current_attempt)
          : null,
      },
      position: { x: 0, y: 0 },
    }));
    const statusByID = new Map(topology.nodes.map((node) => [node.id, node.status]));
    const edges: Edge[] = topology.edges.map((edge) => {
      const sourceStatus = statusByID.get(edge.source);
      const color =
        sourceStatus === "success"
          ? "var(--mantine-color-green-filled)"
          : sourceStatus === "failed"
            ? "var(--mantine-color-red-filled)"
            : sourceStatus === "running"
              ? "var(--mantine-color-blue-filled)"
              : "var(--mantine-color-dimmed)";
      return {
        ...edge,
        animated: sourceStatus === "running",
        style: { stroke: color, strokeWidth: 1.5 },
        markerEnd: { type: MarkerType.ArrowClosed, color, width: 14, height: 14 },
      };
    });

    return { nodes, edges };
  }, [topology]);
  const flow = useStableTopologyLayout(projected, topology.stages, RUN_NODE_W, RUN_NODE_H);

  return (
    <Card
      padding="0"
      mb="xl"
      shadow="sm"
      radius="md"
      withBorder
      style={{ overflow: "hidden", position: "relative" }}
    >
      <div style={{ height: `${height}px` }}>
        <ReactFlow
          {...flow}
          nodeTypes={runNodeTypes}
          onNodeClick={(_, node) => onTaskClick(node.id)}
          fitView
          fitViewOptions={{ padding: 0.2 }}
          nodesDraggable={false}
          nodesConnectable={false}
          elementsSelectable={false}
          panOnDrag
          zoomOnScroll={false}
          minZoom={0.5}
          maxZoom={1.5}
          proOptions={{ hideAttribution: true }}
        >
          <Background color="var(--graph-grid)" gap={16} />
        </ReactFlow>
      </div>
      <Text
        size="10px"
        c="dimmed"
        style={{ position: "absolute", bottom: 4, right: 8, opacity: 0.6 }}
      >
        Click a node to view logs
      </Text>
    </Card>
  );
}
