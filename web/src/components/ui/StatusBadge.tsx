import { Badge, MantineSize } from "@mantine/core";

const STATUSES = new Map([
  ["pending", { label: "Pending", color: "gray" }],
  ["success", { label: "Success", color: "green" }],
  ["failed", { label: "Failed", color: "red" }],
  ["running", { label: "Running", color: "blue" }],
  ["queued", { label: "Queued", color: "yellow" }],
  ["up_for_retry", { label: "Retrying", color: "orange" }],
  ["cancelled", { label: "Cancelled", color: "gray" }],
  ["waiting", { label: "Waiting", color: "violet" }],
  ["skipped", { label: "Skipped", color: "gray" }],
]);

export function getStatusColor(status: string) {
  return STATUSES.get(status.toLowerCase())?.color ?? "gray";
}

export function getStatusLabel(status: string) {
  return STATUSES.get(status.toLowerCase())?.label ?? status;
}

interface StatusBadgeProps {
  status: string;
  size?: MantineSize;
  className?: string;
}

export function StatusBadge({ status, size = "sm", className }: StatusBadgeProps) {
  const isRunning = status.toLowerCase() === "running";
  return (
    <Badge
      color={getStatusColor(status)}
      variant={isRunning ? "light" : "dot"}
      size={size}
      className={className}
      radius="xl"
    >
      {getStatusLabel(status)}
    </Badge>
  );
}
