#!/usr/bin/env node

import { createHash } from "node:crypto";
import { lstatSync, readFileSync, realpathSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { join } from "node:path";

function reply(message) {
  process.stdout.write(
    `${JSON.stringify({
      continue: false,
      stopReason: "Nagare swarm guard failed",
      systemMessage: message,
    })}\n`,
  );
}

if (!process.env.SWARM_TASK_ID) {
  process.exit(0);
}

let input = {};
try {
  input = JSON.parse(readFileSync(0, "utf8") || "{}");
} catch {
  reply("The swarm guard could not parse the Codex hook payload.");
  process.exit(0);
}

const cwd = realpathSync(input.cwd || process.cwd());
let owned, frozen;
try {
  owned = JSON.parse(process.env.SWARM_OWNED_PATHS || "[]");
  frozen = JSON.parse(process.env.SWARM_FROZEN_TESTS || "{}");
  if (
    !Array.isArray(owned) ||
    owned.some((entry) => typeof entry !== "string") ||
    !frozen ||
    typeof frozen !== "object"
  ) {
    throw new Error("Invalid scope metadata");
  }
} catch {
  reply("The swarm guard could not read the task scope.");
  process.exit(0);
}
const protectedFiles = new Set([
  "go.mod",
  "go.sum",
  "web/package.json",
  "web/package-lock.json",
  "package.json",
  "package-lock.json",
]);

const status = spawnSync(
  "/usr/bin/git",
  [
    "-c",
    "core.hooksPath=/dev/null",
    "-c",
    "core.fsmonitor=false",
    "status",
    "--porcelain=v1",
    "-z",
    "--no-renames",
    "--untracked-files=all",
  ],
  {
    cwd,
    encoding: "utf8",
    env: {
      PATH: "/usr/bin:/bin",
      LC_ALL: "C",
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_CONFIG_GLOBAL: "/dev/null",
    },
  },
);
if (status.status !== 0) {
  reply(
    `The swarm guard could not inspect git status: ${status.stderr?.trim() || status.error?.message || "unknown error"}`,
  );
  process.exit(0);
}

const changed = status.stdout
  .split("\0")
  .filter(Boolean)
  .map((record) => record.slice(3));

const allowed = (path) =>
  owned.some((entry) =>
    entry.endsWith("/") ? path.startsWith(entry) : path === entry,
  );

const outside = changed.filter((path) => !allowed(path));
if (outside.length > 0) {
  reply(`Files outside the owned paths changed: ${outside.join(", ")}`);
  process.exit(0);
}

const dependencyChanges = changed.filter((path) => protectedFiles.has(path));
if (
  dependencyChanges.length > 0 &&
  process.env.SWARM_ALLOW_DEPENDENCIES !== "1"
) {
  reply(
    `Dependency manifests are not approved for this task: ${dependencyChanges.join(", ")}`,
  );
  process.exit(0);
}

for (const [path, expected] of Object.entries(frozen)) {
  let contents;
  try {
    const components = path.split("/");
    if (components.some((part) => !part || part === "." || part === ".."))
      throw new Error("Invalid path");
    const absolute = join(cwd, path);
    if (realpathSync(absolute) !== absolute || !lstatSync(absolute).isFile())
      throw new Error("Invalid file type");
    contents = readFileSync(absolute);
  } catch {
    reply(`Frozen evaluator test was deleted or moved: ${path}`);
    process.exit(0);
  }
  const actual = createHash("sha256").update(contents).digest("hex");
  if (actual !== expected) {
    reply(`Frozen evaluator test was modified: ${path}`);
    process.exit(0);
  }
}

process.exit(0);
