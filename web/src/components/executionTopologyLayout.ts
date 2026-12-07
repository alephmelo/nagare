import { useEffect, useRef } from "react";
import { Position, type Edge, type Node, useEdgesState, useNodesState } from "@xyflow/react";
import "@xyflow/react/dist/style.css";

export function layoutTopologyStages<T extends Node>(
  nodes: readonly T[],
  stages: readonly (readonly string[])[],
  width: number,
  height: number,
  columnGap = 20,
  rowGap = 40
): T[] {
  const byId = new Map(nodes.map((node) => [node.id, node]));
  return stages.flatMap((stage, row) =>
    stage.flatMap((id, column) => {
      const node = byId.get(id);
      if (!node) return [];
      return [
        {
          ...node,
          position: { x: column * (width + columnGap), y: row * (height + rowGap) },
          targetPosition: Position.Top,
          sourcePosition: Position.Bottom,
        },
      ];
    })
  );
}

export function useStableTopologyLayout(
  projected: { nodes: Node[]; edges: Edge[] },
  stages: string[][],
  width: number,
  height: number
) {
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);
  const structure = useRef("");

  useEffect(() => {
    const key = JSON.stringify([stages, projected.edges.map((edge) => edge.id)]);
    if (structure.current !== key) {
      structure.current = key;
      setNodes(layoutTopologyStages(projected.nodes, stages, width, height));
    } else {
      const byID = new Map(projected.nodes.map((node) => [node.id, node]));
      setNodes((previous) =>
        previous.map((node) => {
          const updated = byID.get(node.id);
          return updated ? { ...node, data: updated.data, style: updated.style } : node;
        })
      );
    }
    setEdges(projected.edges);
  }, [projected, stages, width, height, setNodes, setEdges]);

  return { nodes, edges, onNodesChange, onEdgesChange };
}
