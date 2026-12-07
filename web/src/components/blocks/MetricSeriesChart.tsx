"use client";

import { AreaChart, BarChart } from "@mantine/charts";
import type { ReactNode } from "react";

interface ChartPoint {
  timestamp: string;
  duration: number;
  memory: number;
  cpu: number;
}

const SERIES = {
  duration: { name: "duration", label: "Duration (ms)", color: "teal.6" },
  memory: { name: "memory", label: "Memory (MB)", color: "grape.6" },
  cpu: { name: "cpu", label: "CPU (ms)", color: "orange.6" },
};

const time = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit" });
const date = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric" });
const detail = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
});

export function MetricSeriesChart({
  metric,
  data,
  showDates,
}: {
  metric: keyof ChartPoint & keyof typeof SERIES;
  data: ChartPoint[];
  showDates: boolean;
}) {
  const props = {
    h: 200,
    data,
    dataKey: "timestamp",
    series: [SERIES[metric]],
    gridAxis: "xy" as const,
    tickLine: "xy" as const,
    xAxisProps: {
      tickFormatter: (stamp: string) => (showDates ? date : time).format(new Date(stamp)),
    },
    tooltipProps: {
      labelFormatter: (stamp: ReactNode) =>
        typeof stamp === "string" ? detail.format(new Date(stamp)) : stamp,
    },
  };
  return metric === "memory" ? (
    <BarChart {...props} />
  ) : (
    <AreaChart {...props} curveType="monotone" withDots={false} strokeWidth={2} />
  );
}
