"use client";

import {
  Accordion,
  Alert,
  Button,
  Code,
  Group,
  Skeleton,
  Stack,
  Text,
  Timeline,
} from "@mantine/core";
import { useState } from "react";
import { apiFetch } from "../../lib/apiFetch";
import { runAPI } from "../../lib/routes";
import { useVisibilityPoll } from "../../lib/useVisibilityPoll";

interface ArtifactSummary {
  id: string;
  kind: string;
  media_type: string;
  digest: string;
  size_bytes: number;
  producer: { task_attempt_id: string };
  created_at: string;
  location: { kind: "inline" | "external"; uri?: string };
}

export function RunArtifacts({ runID }: { runID: string }) {
  const [opened, setOpened] = useState<string | null>(null);
  const [artifacts, setArtifacts] = useState<ArtifactSummary[]>();
  const [error, setError] = useState(false);
  const refresh = useVisibilityPoll({
    enabled: opened !== null,
    intervalMs: 10000,
    onPoll: async (signal) => {
      try {
        const response = await apiFetch(`${runAPI(runID)}/artifacts`, { signal });
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        const data = await response.json();
        if (signal.aborted) return;
        if (!Array.isArray(data)) throw new Error("Invalid artifact list");
        setArtifacts(data);
        setError(false);
      } catch {
        if (!signal.aborted) setError(true);
      }
    },
  });

  return (
    <Accordion value={opened} onChange={setOpened} variant="contained" mb="xl">
      <Accordion.Item value="artifacts">
        <Accordion.Control>Artifacts{artifacts ? ` (${artifacts.length})` : ""}</Accordion.Control>
        <Accordion.Panel>
          <Stack gap="md">
            <Button
              variant="light"
              onClick={refresh}
              aria-label="Refresh artifacts"
              w="fit-content"
            >
              Refresh
            </Button>
            {error && <Alert color="red">Could not load artifacts for this run.</Alert>}
            {artifacts === undefined ? (
              error ? null : (
                <Skeleton height={56} />
              )
            ) : artifacts.length === 0 ? (
              <Text c="dimmed" size="sm">
                No artifacts have been published for this run.
              </Text>
            ) : (
              <Timeline bulletSize={14} lineWidth={2}>
                {artifacts.map((artifact) => (
                  <Timeline.Item key={artifact.id} title={artifact.id}>
                    <Stack gap={4} style={{ overflowWrap: "anywhere" }}>
                      <Group gap="xs">
                        <Text size="sm">{artifact.kind}</Text>
                        <Text size="xs" c="dimmed">
                          {artifact.media_type} · {artifact.size_bytes.toLocaleString()} bytes
                        </Text>
                      </Group>
                      <Text component="time" dateTime={artifact.created_at} size="xs" c="dimmed">
                        {new Date(artifact.created_at).toLocaleString()}
                      </Text>
                      <Text size="xs">Task attempt {artifact.producer.task_attempt_id}</Text>
                      <div>
                        <Code>{artifact.digest}</Code>
                      </div>
                      {artifact.location.kind === "external" && (
                        <Text size="xs" c="dimmed" ff="monospace">
                          {artifact.location.uri}
                        </Text>
                      )}
                    </Stack>
                  </Timeline.Item>
                ))}
              </Timeline>
            )}
          </Stack>
        </Accordion.Panel>
      </Accordion.Item>
    </Accordion>
  );
}
