"use client";

import { ActionIcon, Button, Group, Switch, Tooltip } from "@mantine/core";
import { notifications } from "@mantine/notifications";
import { IconPlayerPlay } from "@tabler/icons-react";
import { useRouter } from "next/navigation";
import { useState } from "react";
import { apiFetch } from "../../lib/apiFetch";
import { dagAPI, runHref } from "../../lib/routes";
import type { Dag, Run } from "../../lib/workflows";

function useWorkflowTrigger(id: string) {
  const router = useRouter();
  const [triggering, setTriggering] = useState(false);

  async function trigger() {
    setTriggering(true);
    try {
      const response = await apiFetch(`${dagAPI(id)}/runs`, { method: "POST" });
      if (!response.ok) throw new Error(`Request failed (${response.status})`);
      const run: Run = await response.json();
      router.push(runHref(run.ID));
    } catch {
      notifications.show({
        title: "Trigger Failed",
        message: `Could not start ${id}.`,
        color: "red",
      });
    } finally {
      setTriggering(false);
    }
  }

  return { trigger, triggering };
}

export function TriggerWorkflowButton({ id }: { id: string }) {
  const { trigger, triggering } = useWorkflowTrigger(id);
  return (
    <Button leftSection={<IconPlayerPlay size={16} />} onClick={trigger} loading={triggering}>
      Trigger Workflow
    </Button>
  );
}

export function WorkflowRowActions({
  dag,
  onPaused,
}: {
  dag: Dag;
  onPaused: (id: string, paused: boolean) => void;
}) {
  const { trigger, triggering } = useWorkflowTrigger(dag.ID);
  const [updating, setUpdating] = useState(false);
  const action = dag.Paused ? "activate" : "pause";

  async function togglePaused() {
    setUpdating(true);
    try {
      const response = await apiFetch(`${dagAPI(dag.ID)}/${action}`, { method: "POST" });
      if (!response.ok) throw new Error(`Request failed (${response.status})`);
      onPaused(dag.ID, !dag.Paused);
      notifications.show({
        title: dag.Paused ? "Workflow Activated" : "Workflow Paused",
        message: dag.Paused
          ? `${dag.ID} will run on schedule.`
          : `Scheduled runs for ${dag.ID} are suspended.`,
        color: dag.Paused ? "green" : "yellow",
      });
    } catch {
      notifications.show({
        title: "Action Failed",
        message: `Could not ${action} ${dag.ID}.`,
        color: "red",
      });
    } finally {
      setUpdating(false);
    }
  }

  return (
    <Group gap="xs" justify="flex-end" wrap="nowrap">
      <Tooltip label={dag.Paused ? "Activate workflow" : "Pause workflow"} position="left">
        <Switch
          aria-label={`Activate workflow ${dag.ID}`}
          checked={!dag.Paused}
          disabled={updating}
          size="sm"
          color="blue"
          onChange={togglePaused}
        />
      </Tooltip>
      <Tooltip label="Trigger workflow" position="left">
        <ActionIcon
          aria-label={`Trigger workflow ${dag.ID}`}
          variant="light"
          color="blue"
          onClick={trigger}
          loading={triggering}
        >
          <IconPlayerPlay size={16} />
        </ActionIcon>
      </Tooltip>
    </Group>
  );
}
