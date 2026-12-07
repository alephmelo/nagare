import { Badge, MantineSize } from "@mantine/core";
import { IconUser, IconRobot, IconActivity, IconWebhook } from "@tabler/icons-react";

const TRIGGERS = new Map([
  ["manual", { label: "Manual", color: "blue", icon: IconUser }],
  ["scheduled", { label: "Scheduled", color: "teal", icon: IconRobot }],
  ["triggered", { label: "Triggered", color: "violet", icon: IconActivity }],
  ["webhook", { label: "Webhook", color: "cyan", icon: IconWebhook }],
]);

export const triggerOptions = Array.from(TRIGGERS, ([value, { label }]) => ({ value, label }));

export function TriggerBadge({ trigger, size = "sm" }: { trigger: string; size?: MantineSize }) {
  const {
    label,
    color,
    icon: Icon,
  } = TRIGGERS.get(trigger.toLowerCase()) ?? {
    label: trigger || "Unknown",
    color: "gray",
    icon: IconActivity,
  };
  return (
    <Badge variant="outline" color={color} size={size} radius="xl" leftSection={<Icon size={12} />}>
      {label}
    </Badge>
  );
}
