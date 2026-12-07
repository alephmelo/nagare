#!/usr/bin/env node

import { createHash, randomUUID } from "node:crypto";
import {
  constants,
  cpSync,
  existsSync,
  lstatSync,
  mkdtempSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { Socket } from "node:net";
import { fileURLToPath } from "node:url";
import { spawn, spawnSync } from "node:child_process";

const releaseDir = resolve(
  process.env.SWARM_RELEASE ||
    join(dirname(fileURLToPath(import.meta.url)), ".."),
);
const swarmHome = resolve(
  process.env.SWARM_HOME ||
    join(process.env.HOME || process.cwd(), ".local/share/nagare-swarm"),
);
const repo = resolve(process.env.SWARM_REPO || process.cwd());
const backlogPath = existsSync(join(releaseDir, "backlog.json"))
  ? join(releaseDir, "backlog.json")
  : join(repo, "swarm", "backlog.json");
const schemaDir = existsSync(join(releaseDir, "references"))
  ? join(releaseDir, "references")
  : join(repo, ".agents", "skills", "run-nagare-swarm", "references");
const runsDir = join(swarmHome, "runs");
const worktreesDir = join(swarmHome, "worktrees");
const activeRunPath = join(swarmHome, "active-run");
const lockPath = join(swarmHome, "state.lockfile");
const codexBin = process.env.CODEX_BIN || "codex";
const nodeBinary = realpathSync(process.execPath);
const nodeBinDir = dirname(nodeBinary);
const npmPath = join(nodeBinDir, "npm");
const npmCLI = existsSync(npmPath) ? realpathSync(npmPath) : null;
const npmRoot = npmCLI?.endsWith("/node_modules/npm/bin/npm-cli.js")
  ? dirname(dirname(npmCLI))
  : null;
const maxCheckFailureOutput = 12 * 1024;
const maxFailureContext = 24 * 1024;
const safeCommandPath = [
  "/Applications/Xcode.app/Contents/Developer/usr/bin",
  "/opt/homebrew/bin",
  "/usr/local/bin",
  "/usr/bin",
  "/bin",
  "/usr/sbin",
  "/sbin",
  "/Library/Apple/usr/bin",
  nodeBinDir,
]
  .filter((path) => existsSync(path))
  .join(":");
const dependencyFiles = new Set([
  "go.mod",
  "go.sum",
  "web/package.json",
  "web/package-lock.json",
  "package.json",
  "package-lock.json",
]);
const runtimeBundleFiles = [
  "nagare",
  "nagare.yaml",
  "dags/architecture-swarm.yaml",
  "backlog.json",
  "scripts/swarmctl.mjs",
  "scripts/swarm-stop-check.mjs",
  "references/planner.schema.json",
  "references/agent.schema.json",
  "references/reviewer.schema.json",
];
const controlFileMappings = {
  "nagare.yaml": "swarm/nagare-swarm.yaml",
  "dags/architecture-swarm.yaml": "swarm/dags/architecture-swarm.yaml",
  "backlog.json": "swarm/backlog.json",
  "scripts/swarmctl.mjs":
    ".agents/skills/run-nagare-swarm/scripts/swarmctl.mjs",
  "scripts/swarm-stop-check.mjs": ".codex/hooks/swarm-stop-check.mjs",
  "references/planner.schema.json":
    ".agents/skills/run-nagare-swarm/references/planner.schema.json",
  "references/agent.schema.json":
    ".agents/skills/run-nagare-swarm/references/agent.schema.json",
  "references/reviewer.schema.json":
    ".agents/skills/run-nagare-swarm/references/reviewer.schema.json",
};
let appleToolchainEnvironment;
const worktreeGitPointers = new Map();
const childGroups = new Set();
const temporaryRoots = new Set();
let stopping = false;
process.umask(0o077);

function log(message) {
  process.stdout.write(`[swarm] ${message}\n`);
}

function fail(message) {
  throw new Error(message);
}

function boundedText(value, limit, suffix) {
  if (!value) return null;
  const text = String(value);
  if (text.length <= limit) return text;
  return `${text.slice(0, limit - suffix.length)}${suffix}`;
}

function mergeFailureContext(previousFailure, currentFailure) {
  const suffix = "\n[older failure context truncated]";
  const previous = boundedText(previousFailure, maxFailureContext, suffix);
  const current = boundedText(currentFailure, maxFailureContext, suffix);
  if (!current) return previous;
  if (!previous || previous === current) {
    return current;
  }
  const combined = `Latest attempt failure:\n${current}\n\nEarlier attempt context:\n${previous}`;
  return boundedText(combined, maxFailureContext, suffix);
}

function appendOutputTail(current, chunk) {
  return `${current}${chunk.toString("utf8")}`.slice(-maxCheckFailureOutput);
}

function beginTaskAttempt(taskState, baseCommit, lease) {
  const previousFailure = mergeFailureContext(
    taskState.previousFailure,
    taskState.error,
  );
  taskState.status = "running";
  taskState.attempts += 1;
  taskState.baseCommit = baseCommit;
  taskState.previousFailure = previousFailure;
  taskState.error = null;
  taskState.lease = lease;
  return {
    attempt: taskState.attempts,
    previousFailure,
  };
}

async function terminateProcessGroup(pid) {
  if (!Number.isInteger(pid) || pid < 1 || process.platform === "win32") {
    return;
  }
  try {
    process.kill(-pid, "SIGTERM");
  } catch (error) {
    if (error.code === "ESRCH") return;
    throw error;
  }
  await new Promise((resolvePromise) => setTimeout(resolvePromise, 250));
  try {
    process.kill(-pid, "SIGKILL");
  } catch (error) {
    if (error.code !== "ESRCH") throw error;
  }
}

async function stopChildGroup(pid) {
  try {
    await terminateProcessGroup(pid);
  } finally {
    childGroups.delete(pid);
  }
}

async function stopRunner(signal) {
  if (stopping) return;
  stopping = true;
  await Promise.allSettled([...childGroups].map(stopChildGroup));
  for (const root of temporaryRoots) {
    rmSync(root, { recursive: true, force: true });
  }
  process.exit(signal === "SIGINT" ? 130 : 143);
}

function registerTemporaryRoot(parent, prefix) {
  const root = mkdtempSync(join(parent, prefix));
  temporaryRoots.add(root);
  return root;
}

function removeTemporaryRoot(root) {
  rmSync(root, { recursive: true, force: true });
  temporaryRoots.delete(root);
}

function spawnManaged(command, args, options) {
  if (stopping) fail("Swarm runner is stopping");
  const child = spawn(
    process.execPath,
    [fileURLToPath(import.meta.url), "supervise-child", command, ...args],
    { ...options, detached: true, stdio: [...options.stdio, "pipe"] },
  );
  if (child.pid) childGroups.add(child.pid);
  child.stdio[3].on("error", () => {});
  return child;
}

function superviseChild(command, args) {
  const liveness = new Socket({ fd: 3, readable: true, writable: false });
  liveness.resume();
  // The runner holds the write end of this pipe. If it disappears, the
  // supervisor terminates its group without trusting a persisted PID.
  const orphaned = () => process.kill(-process.pid, "SIGTERM");
  liveness.once("end", orphaned);
  liveness.once("error", orphaned);
  process.once("SIGTERM", () => {
    stopping = true;
    setTimeout(() => process.kill(-process.pid, "SIGKILL"), 250);
  });
  const child = spawn(command, args, { stdio: "inherit" });
  child.once("error", (error) => {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 1;
    liveness.destroy();
  });
  child.once("exit", (code) => {
    if (!stopping) {
      process.exitCode = code ?? 1;
      liveness.destroy();
    }
  });
}

function run(command, args, options = {}) {
  const result = spawnSync(command, args, {
    cwd: options.cwd || repo,
    encoding: "utf8",
    env: options.env || process.env,
    stdio: options.inherit ? "inherit" : "pipe",
  });
  if (result.status !== 0 && !options.allowFailure) {
    const detail = [result.stdout, result.stderr]
      .filter(Boolean)
      .join("\n")
      .trim();
    fail(
      `${command} ${args.join(" ")} failed with exit ${result.status}${detail ? `\n${detail}` : ""}`,
    );
  }
  return result;
}

function git(args, cwd = repo, options = {}) {
  const worktree = worktreeGitPointers.get(resolve(cwd));
  if (worktree) {
    const pointer = join(cwd, ".git");
    if (
      realpathSync(cwd) !== worktree.root ||
      !lstatSync(pointer).isFile() ||
      !readFileSync(pointer).equals(worktree.pointer)
    ) {
      fail(`Git metadata pointer changed in ${cwd}`);
    }
  } else if (resolve(cwd) !== repo) {
    fail(`Git operation requires a registered worktree: ${cwd}`);
  }
  return run(
    "/usr/bin/git",
    [
      "-c",
      "core.hooksPath=/dev/null",
      "-c",
      "core.fsmonitor=false",
      "-c",
      "core.sshCommand=false",
      "-c",
      "protocol.ext.allow=never",
      "-c",
      "core.attributesFile=/dev/null",
      "-c",
      "submodule.recurse=false",
      "-c",
      "commit.gpgSign=false",
      ...args,
    ],
    {
      cwd,
      ...options,
      env: {
        PATH: safeCommandPath,
        HOME: process.env.HOME,
        LC_ALL: "C",
        GIT_CONFIG_NOSYSTEM: "1",
        GIT_CONFIG_GLOBAL: "/dev/null",
        GIT_TERMINAL_PROMPT: "0",
      },
    },
  );
}

function registerWorktree(path) {
  const pointer = join(path, ".git");
  if (!lstatSync(pointer).isFile()) fail(`Invalid Git pointer in ${path}`);
  worktreeGitPointers.set(resolve(path), {
    root: realpathSync(path),
    pointer: readFileSync(pointer),
  });
}

function gitText(args, cwd = repo) {
  return git(args, cwd).stdout.trim();
}

function readJSON(path) {
  return JSON.parse(readFileSync(path, "utf8"));
}

function writeJSONAtomic(path, value) {
  writeTextAtomic(path, `${JSON.stringify(value, null, 2)}\n`);
}

function writeTextAtomic(path, text) {
  mkdirSync(dirname(path), { recursive: true });
  const temp = `${path}.${randomUUID()}.tmp`;
  try {
    writeFileSync(temp, text, { flag: "wx", mode: 0o600 });
    renameSync(temp, path);
  } finally {
    rmSync(temp, { force: true });
  }
}

async function withLock(callback) {
  mkdirSync(swarmHome, { recursive: true });
  // The OS owns the lock. The helper exits when this runner closes its stdin,
  // including when the runner is interrupted or killed.
  const lock = spawn(
    "/usr/bin/lockf",
    [
      "-k",
      "-t",
      "60",
      lockPath,
      "/bin/sh",
      "-c",
      "printf ready; exec /bin/cat >/dev/null",
    ],
    { stdio: ["pipe", "pipe", "inherit"], detached: true },
  );
  lock.stdin.on("error", () => {});
  const closed = new Promise((done) => lock.once("close", done));
  try {
    await new Promise((ready, reject) => {
      lock.stdout.once("data", ready);
      lock.once("error", reject);
      lock.once("close", (code) =>
        reject(new Error(`Could not acquire swarm state lock (exit ${code})`)),
      );
    });
    return callback();
  } finally {
    lock.stdin.end();
    await closed;
  }
}

function activeRunID() {
  if (!existsSync(activeRunPath)) fail("No active swarm run. Trigger the DAG.");
  return readFileSync(activeRunPath, "utf8").trim();
}

function statePath(runID = activeRunID()) {
  return join(runsDir, runID, "state.json");
}

function readState(runID = activeRunID()) {
  return readJSON(statePath(runID));
}

function updateState(mutator) {
  return withLock(() => {
    const runID = activeRunID();
    const state = readState(runID);
    const result = mutator(state);
    state.updatedAt = new Date().toISOString();
    writeJSONAtomic(statePath(runID), state);
    return result === undefined ? state : result;
  });
}

function processIsAlive(pid) {
  if (!Number.isInteger(pid) || pid < 1) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error.code === "EPERM";
  }
}

function leaseIsActive(lease) {
  return lease && typeof lease.owner === "string" && processIsAlive(lease.pid);
}

function requireLowerWavesIntegrated(state, wave, subject) {
  if (!Array.isArray(state.integratedWaves)) {
    fail(`${subject}: run state has no integrated wave list`);
  }
  for (let lowerWave = 1; lowerWave < wave; lowerWave += 1) {
    if (!state.integratedWaves.includes(lowerWave)) {
      fail(`${subject}: lower wave ${lowerWave} is not integrated`);
    }
    const incompleteTask = state.taskSpecs.find(
      (task) =>
        task.wave === lowerWave &&
        state.tasks[task.id]?.status !== "integrated",
    );
    if (incompleteTask) {
      fail(
        `${subject}: lower wave ${lowerWave} has non-integrated task ${incompleteTask.id}`,
      );
    }
  }
}

function claimTask(taskID) {
  return withLock(() => {
    const runID = activeRunID();
    const state = readState(runID);
    const task = state.taskSpecs.find((candidate) => candidate.id === taskID);
    if (!task) fail(`Unknown task ${taskID}`);
    requireLowerWavesIntegrated(state, task.wave, taskID);
    const taskState = state.tasks[taskID];
    if (["completed", "integrated"].includes(taskState.status)) {
      return { skip: true, status: taskState.status };
    }
    if (taskState.status === "running" && leaseIsActive(taskState.lease)) {
      fail(`${taskID}: already owned by live runner ${taskState.lease.owner}`);
    }
    const activeTasks = Object.values(state.tasks).filter(
      (candidate) =>
        candidate.status === "running" && leaseIsActive(candidate.lease),
    ).length;
    const maxParallelTasks =
      state.maxParallelTasks ?? loadBacklog().maxParallelTasks;
    if (activeTasks >= maxParallelTasks) {
      fail(`${taskID}: ${maxParallelTasks} task leases are already active`);
    }
    for (const dependency of task.dependsOn) {
      if (state.tasks[dependency].status !== "integrated") {
        fail(`${taskID}: dependency ${dependency} is not integrated`);
      }
    }

    const lease = {
      owner: randomUUID(),
      pid: process.pid,
      claimedAt: new Date().toISOString(),
      expiresAt: new Date(Date.now() + 7 * 60 * 60_000).toISOString(),
    };
    const { attempt, previousFailure } = beginTaskAttempt(
      taskState,
      state.integrationHead,
      lease,
    );
    state.updatedAt = new Date().toISOString();
    writeJSONAtomic(statePath(runID), state);
    return {
      skip: false,
      initial: structuredClone(state),
      task,
      attempt,
      baseCommit: state.integrationHead,
      previousFailure,
      lease,
    };
  });
}

function updateClaimedTask(taskID, owner, mutator) {
  return updateState((state) => {
    if (state.tasks[taskID].lease?.owner !== owner) {
      fail(`${taskID}: task lease ownership was lost`);
    }
    mutator(state.tasks[taskID], state);
  });
}

function claimIntegration(wave) {
  return withLock(() => {
    const runID = activeRunID();
    const state = readState(runID);
    requireLowerWavesIntegrated(state, wave, `wave ${wave}`);
    if (state.integratedWaves.includes(wave)) {
      return { skip: true };
    }
    state.integrationLeases ||= {};
    if (leaseIsActive(state.integrationLeases[wave])) {
      fail(
        `wave ${wave}: already owned by live runner ${state.integrationLeases[wave].owner}`,
      );
    }
    const tasks = state.taskSpecs.filter((task) => task.wave === wave);
    if (tasks.length === 0) fail(`No tasks in wave ${wave}`);
    for (const task of tasks) {
      if (state.tasks[task.id].status !== "completed") {
        fail(`wave ${wave}: task ${task.id} is not completed`);
      }
    }
    const lease = {
      owner: randomUUID(),
      pid: process.pid,
      claimedAt: new Date().toISOString(),
      expiresAt: new Date(Date.now() + 3 * 60 * 60_000).toISOString(),
    };
    state.integrationLeases[wave] = lease;
    state.updatedAt = new Date().toISOString();
    writeJSONAtomic(statePath(runID), state);
    return {
      skip: false,
      initial: structuredClone(state),
      tasks,
      lease,
    };
  });
}

function updateClaimedIntegration(wave, owner, mutator) {
  return updateState((state) => {
    if (state.integrationLeases?.[wave]?.owner !== owner) {
      fail(`wave ${wave}: integration lease ownership was lost`);
    }
    mutator(state);
  });
}

function claimFinalization() {
  return withLock(() => {
    const runID = activeRunID();
    const state = readState(runID);
    if (state.status === "completed") {
      return { skip: true, branch: state.branch };
    }
    if (leaseIsActive(state.finalizeLease)) {
      fail(
        `finalize: already owned by live runner ${state.finalizeLease.owner}`,
      );
    }
    const incomplete = Object.entries(state.tasks)
      .filter(([, task]) => task.status !== "integrated")
      .map(([id]) => id);
    if (incomplete.length > 0) {
      fail(
        `Cannot finalize; tasks are not integrated: ${incomplete.join(", ")}`,
      );
    }
    const lease = {
      owner: randomUUID(),
      pid: process.pid,
      claimedAt: new Date().toISOString(),
      expiresAt: new Date(Date.now() + 30 * 60_000).toISOString(),
    };
    state.finalizeLease = lease;
    state.updatedAt = new Date().toISOString();
    writeJSONAtomic(statePath(runID), state);
    return { skip: false, initial: structuredClone(state), lease };
  });
}

function loadBacklog() {
  if (!existsSync(backlogPath)) fail(`Missing runtime backlog: ${backlogPath}`);
  return readJSON(backlogPath);
}

function isSafeRelativePath(path) {
  if (typeof path !== "string" || /[\\\u0000-\u001f]/u.test(path)) return false;
  return path
    .replace(/\/$/, "")
    .split("/")
    .every(
      (component) =>
        component &&
        component !== "." &&
        component !== ".." &&
        component.toLowerCase() !== ".git",
    );
}

function pathIsOwned(path, ownedPaths) {
  return ownedPaths.some((entry) =>
    entry.endsWith("/") ? path.startsWith(entry) : path === entry,
  );
}

function ownedPathsOverlap(left, right) {
  const normalizedLeft = left.replace(/\/+$/, "");
  const normalizedRight = right.replace(/\/+$/, "");
  return (
    normalizedLeft === normalizedRight ||
    normalizedLeft.startsWith(`${normalizedRight}/`) ||
    normalizedRight.startsWith(`${normalizedLeft}/`)
  );
}

function isTestFile(path) {
  return (
    /_test\.go$/.test(path) || /\.(test|spec)\.(js|jsx|ts|tsx)$/.test(path)
  );
}

function validateBacklog(backlog) {
  if (backlog.version !== 1) fail("backlog.version must be 1");
  if (!Array.isArray(backlog.tasks) || backlog.tasks.length === 0) {
    fail("backlog.tasks must be a non-empty array");
  }
  if (
    !Number.isInteger(backlog.maxParallelTasks) ||
    backlog.maxParallelTasks < 1 ||
    backlog.maxParallelTasks > 4
  ) {
    fail("backlog.maxParallelTasks must be between 1 and 4");
  }
  if (
    !Number.isInteger(backlog.maxRepairAttempts) ||
    backlog.maxRepairAttempts < 0 ||
    backlog.maxRepairAttempts > 3
  ) {
    fail("backlog.maxRepairAttempts must be between 0 and 3");
  }
  if (
    !Array.isArray(backlog.globalChecks) ||
    backlog.globalChecks.length === 0 ||
    backlog.globalChecks.some((check) => typeof check !== "string" || !check)
  ) {
    fail("backlog.globalChecks must contain shell commands");
  }

  const ids = new Set();
  for (const task of backlog.tasks) {
    if (!/^[a-z0-9][a-z0-9-]*$/.test(task.id || "")) {
      fail(`Invalid task id: ${task.id}`);
    }
    if (ids.has(task.id)) fail(`Duplicate task id: ${task.id}`);
    ids.add(task.id);
    if (!Number.isInteger(task.wave) || task.wave < 1) {
      fail(`Task ${task.id} has an invalid wave`);
    }
    for (const field of ["objective", "architecture"]) {
      if (typeof task[field] !== "string" || !task[field]) {
        fail(`Task ${task.id} is missing ${field}`);
      }
    }
    for (const field of [
      "dependsOn",
      "acceptance",
      "nonGoals",
      "ownedPaths",
      "checks",
    ]) {
      if (!Array.isArray(task[field])) {
        fail(`Task ${task.id}.${field} must be an array`);
      }
    }
    if (task.ownedPaths.length === 0 || task.checks.length === 0) {
      fail(`Task ${task.id} needs owned paths and targeted checks`);
    }
    for (const path of task.ownedPaths) {
      if (!isSafeRelativePath(path)) {
        fail(`Task ${task.id} has unsafe owned path: ${path}`);
      }
    }
  }

  const waves = [...new Set(backlog.tasks.map((task) => task.wave))].sort(
    (left, right) => left - right,
  );
  for (let index = 0; index < waves.length; index += 1) {
    const expectedWave = index + 1;
    if (waves[index] !== expectedWave) {
      fail(
        `Backlog waves must be contiguous starting at 1; missing wave ${expectedWave}`,
      );
    }
  }

  for (let leftIndex = 0; leftIndex < backlog.tasks.length; leftIndex += 1) {
    const leftTask = backlog.tasks[leftIndex];
    for (
      let rightIndex = leftIndex + 1;
      rightIndex < backlog.tasks.length;
      rightIndex += 1
    ) {
      const rightTask = backlog.tasks[rightIndex];
      if (leftTask.wave !== rightTask.wave) continue;
      for (const leftPath of leftTask.ownedPaths) {
        for (const rightPath of rightTask.ownedPaths) {
          if (ownedPathsOverlap(leftPath, rightPath)) {
            fail(
              `Tasks ${leftTask.id} and ${rightTask.id} have overlapping owned paths in wave ${leftTask.wave}: ${leftPath} and ${rightPath}`,
            );
          }
        }
      }
    }
  }

  for (const task of backlog.tasks) {
    for (const dependency of task.dependsOn) {
      if (!ids.has(dependency)) {
        fail(`Task ${task.id} depends on unknown task ${dependency}`);
      }
      const predecessor = backlog.tasks.find(
        (candidate) => candidate.id === dependency,
      );
      if (predecessor.wave >= task.wave) {
        fail(`Task ${task.id} must depend only on tasks from an earlier wave`);
      }
    }
  }
}

function parseYAMLScalar(value, context) {
  const scalar = value.trim();
  if (!scalar) fail(`${context} must not be empty`);
  if (scalar.startsWith("'")) {
    if (!scalar.endsWith("'") || scalar.length < 2) {
      fail(`Could not parse ${context}`);
    }
    return scalar.slice(1, -1).replaceAll("''", "'");
  }
  if (scalar.startsWith('"')) {
    try {
      return JSON.parse(scalar);
    } catch {
      fail(`Could not parse ${context}`);
    }
  }
  return scalar;
}

function parseInlineYAMLList(value, context) {
  const list = value.trim();
  if (list === "[]") return [];
  if (!list.startsWith("[") || !list.endsWith("]")) {
    fail(`Could not parse ${context}`);
  }
  return list
    .slice(1, -1)
    .split(",")
    .map((item, index) => parseYAMLScalar(item, `${context}[${index}]`));
}

function parseSwarmDAG(dagText) {
  const lines = dagText.split(/\r?\n/);
  const tasksHeaders = lines
    .map((line, index) => (/^tasks:\s*(?:#.*)?$/.test(line) ? index : -1))
    .filter((index) => index >= 0);
  if (tasksHeaders.length !== 1) {
    fail("DAG must contain exactly one top-level tasks list");
  }

  const tasks = [];
  let current = null;
  let collectingDependencies = false;
  for (let index = tasksHeaders[0] + 1; index < lines.length; index += 1) {
    const line = lines[index];
    if (/^\S/.test(line) && !/^#/.test(line)) break;
    if (/^\s*(?:#.*)?$/.test(line)) continue;

    const taskStart = line.match(/^ {2}- id:\s*(.+?)\s*$/);
    if (taskStart) {
      if (current) tasks.push(current);
      current = {
        id: parseYAMLScalar(taskStart[1], `DAG task id at line ${index + 1}`),
        type: null,
        command: null,
        dependsOn: [],
        hasDependsOn: false,
      };
      collectingDependencies = false;
      continue;
    }
    if (/^ {2}-\s+/.test(line)) {
      fail(`Every DAG task must start with an id at line ${index + 1}`);
    }
    if (!current) {
      fail(`Could not parse DAG tasks at line ${index + 1}`);
    }

    const dependency = line.match(/^ {6}-\s*(.+?)\s*$/);
    if (dependency) {
      if (!collectingDependencies) {
        fail(`Unexpected DAG list item at line ${index + 1}`);
      }
      current.dependsOn.push(
        parseYAMLScalar(dependency[1], `DAG dependency at line ${index + 1}`),
      );
      continue;
    }

    const property = line.match(/^ {4}([a-zA-Z0-9_]+):(?:\s*(.*))?$/);
    if (!property) {
      if (collectingDependencies) {
        fail(`Could not parse DAG dependencies at line ${index + 1}`);
      }
      continue;
    }
    collectingDependencies = false;
    const [, key, rawValue = ""] = property;
    if (key === "id") {
      fail(`DAG task ${current.id} declares id more than once`);
    }
    if (key === "type" || key === "command") {
      if (current[key] !== null) {
        fail(`DAG task ${current.id} declares ${key} more than once`);
      }
      current[key] = parseYAMLScalar(rawValue, `DAG task ${current.id}.${key}`);
    } else if (key === "depends_on") {
      if (current.hasDependsOn) {
        fail(`DAG task ${current.id} declares depends_on more than once`);
      }
      current.hasDependsOn = true;
      if (rawValue.trim()) {
        current.dependsOn = parseInlineYAMLList(
          rawValue,
          `DAG task ${current.id}.depends_on`,
        );
      } else {
        collectingDependencies = true;
      }
    }
  }
  if (current) tasks.push(current);
  if (tasks.length === 0) fail("DAG tasks must be a non-empty list");
  return tasks;
}

function validateDAGTopology(dagText, backlog) {
  const dagTasks = parseSwarmDAG(dagText);
  const expected = new Map();
  const commandPrefix = 'node "$SWARM_RELEASE/scripts/swarmctl.mjs"';
  const addExpected = (id, task) => {
    if (expected.has(id)) {
      fail(`Backlog task IDs collide at DAG task id ${id}`);
    }
    expected.set(id, task);
  };
  addExpected("initialize", {
    command: `${commandPrefix} init-run`,
    dependsOn: [],
  });

  const waves = [...new Set(backlog.tasks.map((task) => task.wave))].sort(
    (left, right) => left - right,
  );
  for (const wave of waves) {
    const waveTasks = backlog.tasks.filter((task) => task.wave === wave);
    const priorBarrier =
      wave === 1 ? "initialize" : `integrate_wave_${wave - 1}`;
    for (const task of waveTasks) {
      const dagTaskID = task.id.replaceAll("-", "_");
      addExpected(dagTaskID, {
        command: `${commandPrefix} execute-task ${task.id}`,
        dependsOn: [priorBarrier],
      });
    }
    addExpected(`integrate_wave_${wave}`, {
      command: `${commandPrefix} integrate-wave ${wave}`,
      dependsOn: waveTasks.map((task) => task.id.replaceAll("-", "_")),
    });
  }
  addExpected("finalize", {
    command: `${commandPrefix} finalize`,
    dependsOn: [`integrate_wave_${waves.at(-1)}`],
  });

  const actual = new Map();
  for (const task of dagTasks) {
    if (actual.has(task.id)) fail(`DAG has duplicate task id ${task.id}`);
    actual.set(task.id, task);
  }
  const missing = [...expected.keys()].filter((id) => !actual.has(id));
  const unexpected = [...actual.keys()].filter((id) => !expected.has(id));
  if (missing.length > 0 || unexpected.length > 0) {
    fail(
      `DAG task set does not match backlog and integration barriers` +
        `${missing.length > 0 ? `; missing: ${missing.join(", ")}` : ""}` +
        `${unexpected.length > 0 ? `; unexpected: ${unexpected.join(", ")}` : ""}`,
    );
  }

  for (const [id, expectedTask] of expected) {
    const actualTask = actual.get(id);
    if (actualTask.type !== "command") {
      fail(`DAG task ${id} must have type command`);
    }
    if (actualTask.command !== expectedTask.command) {
      fail(`DAG task ${id} has an unexpected command`);
    }
    const actualDependencies = new Set(actualTask.dependsOn);
    const expectedDependencies = new Set(expectedTask.dependsOn);
    if (
      actualDependencies.size !== actualTask.dependsOn.length ||
      actualDependencies.size !== expectedDependencies.size ||
      [...expectedDependencies].some(
        (dependency) => !actualDependencies.has(dependency),
      )
    ) {
      fail(
        `DAG task ${id} must depend exactly on: ${expectedTask.dependsOn.join(", ") || "(none)"}`,
      );
    }
  }
}

function createManifest(sourceCommit) {
  if (!/^[0-9a-f]{40}$/.test(sourceCommit || "")) {
    fail("create-manifest requires a full source commit SHA");
  }
  const files = {};
  for (const path of runtimeBundleFiles) {
    const absolute = join(releaseDir, path);
    if (!existsSync(absolute)) fail(`Missing release file ${path}`);
    files[path] = sha256File(absolute);
  }
  writeJSONAtomic(join(releaseDir, "manifest.json"), {
    version: 2,
    sourceCommit,
    installedAt: new Date().toISOString(),
    files,
  });
  log(`Wrote release manifest for ${sourceCommit}`);
}

function validateManifest() {
  const manifestPath = join(releaseDir, "manifest.json");
  if (!existsSync(manifestPath)) {
    if (process.env.SWARM_RELEASE) {
      fail(`Pinned release is missing manifest: ${manifestPath}`);
    }
    return null;
  }
  const manifest = readJSON(manifestPath);
  if (
    manifest.version !== 2 ||
    !/^[0-9a-f]{40}$/.test(manifest.sourceCommit || "") ||
    !manifest.files ||
    typeof manifest.files !== "object" ||
    Object.keys(manifest.files).length !== runtimeBundleFiles.length
  ) {
    fail("Pinned release manifest is malformed");
  }
  for (const path of runtimeBundleFiles) {
    const expected = manifest.files[path];
    const absolute = join(releaseDir, path);
    if (
      !/^[0-9a-f]{64}$/.test(expected || "") ||
      !existsSync(absolute) ||
      !lstatSync(absolute).isFile()
    ) {
      fail(`Pinned release manifest is missing ${path}`);
    }
    if (sha256File(absolute) !== expected) {
      fail(`Pinned release integrity check failed for ${path}`);
    }
  }
  return manifest;
}

function validateRuntime() {
  const backlog = loadBacklog();
  validateBacklog(backlog);
  for (const path of [
    join(schemaDir, "planner.schema.json"),
    join(schemaDir, "agent.schema.json"),
    join(schemaDir, "reviewer.schema.json"),
  ]) {
    readJSON(path);
  }
  const runtimeDAG = join(releaseDir, "dags", "architecture-swarm.yaml");
  const dag = existsSync(runtimeDAG)
    ? runtimeDAG
    : join(repo, "swarm", "dags", "architecture-swarm.yaml");
  if (!existsSync(dag)) fail(`Missing runtime DAG: ${dag}`);
  validateDAGTopology(readFileSync(dag, "utf8"), backlog);
  validateManifest();
  return backlog;
}

function preflightReady() {
  const inside = gitText(["rev-parse", "--is-inside-work-tree"]);
  if (inside !== "true") fail(`${repo} is not a git worktree`);

  const dirtyTracked = gitText([
    "status",
    "--porcelain=v1",
    "--untracked-files=no",
  ]);
  if (dirtyTracked) {
    fail(
      "The primary checkout has uncommitted tracked changes. Commit or stash them before triggering the swarm.",
    );
  }

  const requiredTracked = [
    "AGENTS.md",
    ".codex/config.toml",
    ".codex/hooks.json",
    ".codex/hooks/swarm-stop-check.mjs",
    ".codex/agents/swarm-foreman.toml",
    ".codex/agents/swarm-planner.toml",
    ".codex/agents/swarm-eval-author.toml",
    ".codex/agents/swarm-implementer.toml",
    ".codex/agents/swarm-reviewer.toml",
    ".codex/agents/swarm-integrator.toml",
    "scripts/nagare-swarm",
    "swarm/backlog.json",
    "swarm/nagare-swarm.yaml",
    "swarm/dags/architecture-swarm.yaml",
    ".agents/skills/run-nagare-swarm/SKILL.md",
    ".agents/skills/run-nagare-swarm/agents/openai.yaml",
    ".agents/skills/run-nagare-swarm/references/operations.md",
    ".agents/skills/run-nagare-swarm/references/planner.schema.json",
    ".agents/skills/run-nagare-swarm/references/agent.schema.json",
    ".agents/skills/run-nagare-swarm/references/reviewer.schema.json",
    ".agents/skills/run-nagare-swarm/scripts/swarmctl.mjs",
  ];
  for (const path of requiredTracked) {
    git(["ls-files", "--error-unmatch", path]);
  }

  const manifest = validateManifest();
  if (!manifest) fail("Ready checks require an installed pinned release");
  const ancestor = git(
    ["merge-base", "--is-ancestor", manifest.sourceCommit, "HEAD"],
    repo,
    {
      allowFailure: true,
    },
  );
  if (ancestor.status !== 0) {
    fail(
      `Pinned binary source ${manifest.sourceCommit} is not an ancestor of the current HEAD`,
    );
  }
  for (const [runtimePath, sourcePath] of Object.entries(controlFileMappings)) {
    if (
      sha256File(join(releaseDir, runtimePath)) !==
      sha256File(join(repo, sourcePath))
    ) {
      fail(
        `Pinned control file ${runtimePath} differs from committed ${sourcePath}; install a new release`,
      );
    }
  }

  run(codexBin, ["--version"]);
  if (process.platform === "darwin" && !existsSync("/usr/bin/sandbox-exec")) {
    fail("Unattended checks require /usr/bin/sandbox-exec on macOS");
  }
  git(["diff", "--check"]);
}

function timestampID() {
  return new Date()
    .toISOString()
    .replace(/\.\d{3}Z$/, "Z")
    .replaceAll(":", "")
    .replaceAll("-", "");
}

function prepareTrigger() {
  validateRuntime();
  preflightReady();
  mkdirSync(runsDir, { recursive: true });

  return withLock(() => {
    if (!existsSync(activeRunPath)) {
      log("No runner state needs recovery before launch");
      return;
    }

    const currentID = readFileSync(activeRunPath, "utf8").trim();
    const currentPath = statePath(currentID);
    if (!existsSync(currentPath)) {
      rmSync(activeRunPath, { force: true });
      log(`Cleared stale active-run pointer ${currentID}`);
      return;
    }

    const current = readJSON(currentPath);
    const head = gitText(["rev-parse", "HEAD"]);
    if (current.status === "running" && current.baseCommit === head) {
      log(`Runner state ${currentID} is resumable at ${head}`);
      return;
    }
    if (current.status === "running") {
      current.status = "abandoned";
      current.abandonedAt = new Date().toISOString();
      current.abandonedReason = `A new committed control release superseded ${current.baseCommit}`;
      writeJSONAtomic(currentPath, current);
      log(`Archived interrupted runner state ${currentID}`);
    } else {
      log(`Archived ${current.status} runner state ${currentID}`);
    }
    rmSync(activeRunPath, { force: true });
  });
}

function initializeRun() {
  const backlog = validateRuntime();
  preflightReady();
  mkdirSync(runsDir, { recursive: true });
  mkdirSync(worktreesDir, { recursive: true });

  return withLock(() => {
    if (existsSync(activeRunPath)) {
      const currentID = readFileSync(activeRunPath, "utf8").trim();
      const currentPath = statePath(currentID);
      if (existsSync(currentPath)) {
        const current = readJSON(currentPath);
        if (current.status === "running") {
          const head = gitText(["rev-parse", "HEAD"]);
          if (current.baseCommit !== head) {
            fail(
              `Active run ${currentID} is based on ${current.baseCommit}; the checkout is now ${head}`,
            );
          }
          log(`Reusing active run ${currentID}`);
          return current;
        }
      }
    }

    const baseCommit = gitText(["rev-parse", "HEAD"]);
    const runID = `${timestampID()}-${baseCommit.slice(0, 10)}-${randomUUID().slice(0, 8)}`;
    const taskState = Object.fromEntries(
      backlog.tasks.map((task) => [
        task.id,
        {
          status: "pending",
          attempts: 0,
          wave: task.wave,
          evalCommit: null,
          implementationCommit: null,
          worktree: null,
          error: null,
          previousFailure: null,
          lease: null,
        },
      ]),
    );
    const state = {
      version: 1,
      runID,
      name: backlog.name,
      status: "running",
      repo,
      releaseDir,
      baseCommit,
      integrationHead: baseCommit,
      integratedWaves: [],
      integrationLeases: {},
      branch: null,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
      maxRepairAttempts: backlog.maxRepairAttempts,
      maxParallelTasks: backlog.maxParallelTasks,
      globalChecks: backlog.globalChecks,
      taskSpecs: backlog.tasks,
      tasks: taskState,
    };
    mkdirSync(join(runsDir, runID, "artifacts"), { recursive: true });
    writeJSONAtomic(statePath(runID), state);
    writeTextAtomic(activeRunPath, `${runID}\n`);
    log(`Initialized run ${runID} at ${baseCommit}`);
    return state;
  });
}

function changedPaths(cwd) {
  const output = git(
    ["status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all"],
    cwd,
  ).stdout;
  if (!output) return [];
  const records = output.split("\0");
  const paths = [];
  for (let index = 0; index < records.length; index += 1) {
    const record = records[index];
    if (!record) continue;
    if (record.length < 4 || record[2] !== " ") {
      fail(`Could not parse git porcelain record ${JSON.stringify(record)}`);
    }
    const status = record.slice(0, 2);
    paths.push(record.slice(3));
    if (status.includes("R") || status.includes("C")) {
      const source = records[++index];
      if (!source) fail("Git rename record is missing its source path");
      paths.push(source);
    }
  }
  return [...new Set(paths)];
}

function trackedPaths(cwd) {
  return git(["ls-files", "-z"], cwd).stdout.split("\0").filter(Boolean);
}

function sha256File(path) {
  return createHash("sha256").update(readFileSync(path)).digest("hex");
}

function freezeTests(cwd, paths) {
  return Object.fromEntries(
    paths.map((path) => {
      if (!checkedFile(cwd, path)) fail(`Cannot freeze missing test: ${path}`);
      return [path, sha256File(join(cwd, path))];
    }),
  );
}

function checkedFile(cwd, path) {
  if (!isSafeRelativePath(path))
    fail(`Unsafe tracked path ${JSON.stringify(path)}`);
  let current = cwd;
  const segments = path.split("/");
  for (const [index, segment] of segments.entries()) {
    current = join(current, segment);
    let entry;
    try {
      entry = lstatSync(current);
    } catch (error) {
      if (error.code === "ENOENT") return false;
      throw error;
    }
    const expected =
      index === segments.length - 1 ? entry.isFile() : entry.isDirectory();
    if (!expected)
      fail(`Expected a regular file beneath the worktree: ${path}`);
  }
  return true;
}

function validateChangedPaths(changed, task, frozenTests) {
  const outside = changed.filter(
    (path) => !isSafeRelativePath(path) || !pathIsOwned(path, task.ownedPaths),
  );
  if (outside.length > 0) {
    fail(
      `Task ${task.id} changed files outside its owned paths: ${outside.join(", ")}`,
    );
  }
  const dependencyChanges = changed.filter((path) => dependencyFiles.has(path));
  if (dependencyChanges.length > 0 && !task.allowDependencies) {
    fail(
      `Task ${task.id} changed unapproved dependency files: ${dependencyChanges.join(", ")}`,
    );
  }
  const frozenChanges = changed.filter((path) =>
    Object.hasOwn(frozenTests, path),
  );
  if (frozenChanges.length > 0)
    fail(`Frozen tests changed: ${frozenChanges.join(", ")}`);
}

function validateScope(cwd, task, frozenTests = {}) {
  const changed = changedPaths(cwd);
  validateChangedPaths(changed, task, frozenTests);
  for (const path of changed) checkedFile(cwd, path);
  for (const [path, expected] of Object.entries(frozenTests)) {
    const absolute = join(cwd, path);
    if (!checkedFile(cwd, path)) fail(`Frozen test was deleted: ${path}`);
    if (sha256File(absolute) !== expected) {
      fail(`Frozen test was modified: ${path}`);
    }
  }
  return changed;
}

function requireHead(cwd, expected) {
  if (gitText(["rev-parse", "HEAD"], cwd) !== expected) {
    fail(`Git HEAD changed unexpectedly in ${cwd}`);
  }
}

function validateCommit(cwd, parent, commit, task, frozenTests) {
  if (
    gitText(["rev-list", "--parents", "-n", "1", commit], cwd) !==
    `${commit} ${parent}`
  ) {
    fail(`Unexpected parent for task ${task.id} commit ${commit}`);
  }
  const diff = git(
    ["diff", "--raw", "-z", "--no-renames", parent, commit, "--"],
    cwd,
  ).stdout;
  const records = diff.split("\0");
  const paths = [];
  for (let index = 0; index < records.length - 1; index += 2) {
    const [oldMode, newMode] = records[index].slice(1).split(" ");
    const path = records[index + 1];
    if (
      ![oldMode, newMode].every((mode) =>
        ["000000", "100644", "100755"].includes(mode),
      ) ||
      !path
    ) {
      fail(`Task ${task.id} committed an unsupported file mode at ${path}`);
    }
    paths.push(path);
  }
  validateChangedPaths(paths, task, frozenTests);
  return paths;
}

function makeWorktree(
  runID,
  name,
  baseCommit,
  attempt,
  needsWebModules = false,
) {
  const root = join(worktreesDir, runID);
  mkdirSync(root, { recursive: true });
  const path = join(root, `${name}-attempt-${attempt}`);
  if (existsSync(path)) {
    fail(`Refusing to overwrite existing worktree ${path}`);
  }
  git(["worktree", "add", "--detach", path, baseCommit]);
  registerWorktree(path);

  const sharedModules = join(repo, "web", "node_modules");
  const worktreeModules = join(path, "web", "node_modules");
  if (
    needsWebModules &&
    existsSync(sharedModules) &&
    !existsSync(worktreeModules)
  ) {
    cpSync(sharedModules, worktreeModules, {
      recursive: true,
      mode: constants.COPYFILE_FICLONE,
      dereference: false,
      verbatimSymlinks: true,
    });
  }
  return path;
}

function pruneIntegratedWorktree(runID, worktree) {
  if (!worktree || !existsSync(worktree)) return;
  try {
    const root = realpathSync(join(worktreesDir, runID));
    const realWorktree = realpathSync(worktree);
    if (dirname(realWorktree) !== root || !lstatSync(worktree).isDirectory()) {
      fail(`Worktree ${worktree} is outside the run directory`);
    }
    // Let Git refuse dirty or locked worktrees so investigation can continue.
    git(["worktree", "remove", worktree]);
  } catch (error) {
    log(`Retained integrated worktree ${worktree}: ${error.message}`);
  }
}

function cleanAgentEnvironment(task, frozenTests) {
  const env = {};
  for (const key of [
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "TERM",
    "CODEX_HOME",
    "CODEX_CA_CERTIFICATE",
    "SSL_CERT_FILE",
  ]) {
    if (process.env[key]) env[key] = process.env[key];
  }
  env.PATH = safeCommandPath;
  env.SWARM_TASK_ID = task.id;
  env.SWARM_OWNED_PATHS = JSON.stringify(task.ownedPaths);
  env.SWARM_FROZEN_TESTS = JSON.stringify(frozenTests);
  env.SWARM_ALLOW_DEPENDENCIES = task.allowDependencies ? "1" : "0";
  env.SWARM_STOP_CHECK_SCRIPT = join(
    releaseDir,
    "scripts",
    "swarm-stop-check.mjs",
  );
  return env;
}

function tomlInlineTable(values) {
  return `{${Object.entries(values)
    .map(([key, value]) => `${key}=${JSON.stringify(value)}`)
    .join(",")}}`;
}

function writeAgentShellProfile(shellHome) {
  writeFileSync(
    join(shellHome, ".zprofile"),
    `export PATH=${shellString(safeCommandPath)}\n`,
    {
      mode: 0o600,
    },
  );
}

async function runCodex({
  role,
  cwd,
  prompt,
  schema,
  artifact,
  sandbox,
  task,
  expectedHead,
  frozenTests = {},
}) {
  requireHead(cwd, expectedHead);
  const before = sandbox === "read-only" ? changeFingerprint(cwd) : null;
  const artifactDir = dirname(artifact);
  mkdirSync(artifactDir, { recursive: true });
  const shellRoot = registerTemporaryRoot(
    "/private/tmp",
    "nagare-swarm-agent-",
  );
  try {
    const shellHome = join(shellRoot, "home");
    const shellTemp = join(shellRoot, "tmp");
    const shellGoCache = join(shellRoot, "go-cache");
    const shellGoPath = join(shellRoot, "go-path");
    const shellNpmCache = join(shellRoot, "npm-cache");
    for (const path of [
      shellHome,
      shellTemp,
      shellGoCache,
      shellGoPath,
      shellNpmCache,
    ]) {
      mkdirSync(path, { recursive: true });
    }
    writeAgentShellProfile(shellHome);
    const { goModCache, goRoot } = toolchainReadablePaths(cwd);
    const shellEnvironment = tomlInlineTable({
      PATH: safeCommandPath,
      HOME: shellHome,
      TMPDIR: shellTemp,
      ZDOTDIR: shellHome,
      GOCACHE: shellGoCache,
      GOMODCACHE: goModCache,
      GOPATH: shellGoPath,
      GOROOT: goRoot,
      GOENV: "off",
      GOTOOLCHAIN: "local",
      npm_config_cache: shellNpmCache,
      USER: "nagare-swarm",
      LOGNAME: "nagare-swarm",
      SHELL: "/bin/sh",
      LANG: process.env.LANG || "C.UTF-8",
      TERM: "dumb",
    });
    const args = [
      "--ask-for-approval",
      "never",
      "exec",
      "--ignore-user-config",
      "--disable",
      "apps",
      "--disable",
      "plugins",
      "--disable",
      "remote_plugin",
      "--disable",
      "in_app_browser",
      "--config",
      'shell_environment_policy.inherit="none"',
      "--config",
      `shell_environment_policy.set=${shellEnvironment}`,
      "--ephemeral",
      "--json",
      "--color",
      "never",
      "--sandbox",
      sandbox,
      "--output-schema",
      schema,
      "--output-last-message",
      artifact,
      "--cd",
      cwd,
      "-",
    ];
    log(`${task.id}: starting ${role} Codex session`);
    const exitCode = await new Promise((resolvePromise, rejectPromise) => {
      const child = spawnManaged(codexBin, args, {
        cwd,
        env: cleanAgentEnvironment(task, frozenTests),
        stdio: ["pipe", "pipe", "pipe"],
      });
      child.stdout.pipe(process.stdout, { end: false });
      child.stderr.pipe(process.stderr, { end: false });
      let settled = false;
      child.on("error", async (error) => {
        if (settled) return;
        settled = true;
        try {
          await stopChildGroup(child.pid);
        } catch (cleanupError) {
          error.cause = cleanupError;
        }
        rejectPromise(error);
      });
      child.on("exit", async (code) => {
        if (settled) return;
        settled = true;
        try {
          await stopChildGroup(child.pid);
          resolvePromise(code);
        } catch (error) {
          rejectPromise(error);
        }
      });
      child.stdin.on("error", () => {});
      child.stdin.end(prompt);
    });
    requireHead(cwd, expectedHead);
    if (before && changeFingerprint(cwd) !== before) {
      fail(`${task.id}: ${role} changed files during a read-only session`);
    }
    if (exitCode !== 0) {
      fail(`${task.id}: ${role} Codex session exited ${exitCode}`);
    }
    if (!existsSync(artifact)) {
      fail(`${task.id}: ${role} did not produce ${artifact}`);
    }
    if (!lstatSync(artifact).isFile() || statSync(artifact).size > 512 * 1024) {
      fail(`${task.id}: ${role} returned an invalid result file`);
    }
    const result = readJSON(artifact);
    if (result?.schema_version !== "1.0") {
      fail(`${task.id}: ${role} returned an unsupported schema version`);
    }
    if (
      role.startsWith("reviewer") &&
      (!["PASS", "FAIL"].includes(result.verdict) ||
        !Array.isArray(result.blockingIssues) ||
        (result.verdict === "PASS" && result.blockingIssues.length > 0))
    ) {
      fail(`${task.id}: ${role} returned an inconsistent verdict`);
    }
    log(`${task.id}: ${role} session completed`);
    return result;
  } finally {
    removeTemporaryRoot(shellRoot);
  }
}

function seatbeltString(value) {
  return `"${value.replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`;
}

function shellString(value) {
  return `'${value.replaceAll("'", `'\\''`)}'`;
}

function isWithin(path, parent) {
  const absolute = resolve(path);
  const root = resolve(parent);
  return absolute === root || absolute.startsWith(`${root}/`);
}

function denyReadDataExcept(root, allowedPaths, includeAncestors = true) {
  const absoluteRoot = existsSync(root) ? realpathSync(root) : resolve(root);
  const exceptions = [];
  for (const allowedPath of allowedPaths) {
    if (!allowedPath) continue;
    let current = existsSync(allowedPath)
      ? realpathSync(allowedPath)
      : resolve(allowedPath);
    if (!isWithin(current, absoluteRoot)) continue;
    exceptions.push(
      `(require-not (subpath ${seatbeltString(current)}))`,
      `(require-not (literal ${seatbeltString(current)}))`,
    );
    if (!includeAncestors) continue;
    while (current !== absoluteRoot) {
      current = dirname(current);
      exceptions.push(`(require-not (literal ${seatbeltString(current)}))`);
    }
  }
  return `(deny file-read-data (require-all (subpath ${seatbeltString(absoluteRoot)}) ${[...new Set(exceptions)].join(" ")}))`;
}

function processIsolationRules(allowSelfControl = false) {
  const selfOperations = [
    "process-info-pidinfo",
    "process-info-pidfdinfo",
    "process-info-dirtycontrol",
    ...(allowSelfControl ? ["process-info-setcontrol"] : []),
  ].join(" ");
  return [
    "(deny process-info*)",
    `(allow ${selfOperations} (target self))`,
    "(deny signal)",
    "(allow signal (target self) (target children) (target same-sandbox))",
    "(deny appleevent-send)",
    '(deny mach-lookup (global-name "com.apple.pboard"))',
    '(deny mach-lookup (global-name "com.apple.pasteboard.1"))',
  ];
}

function toolchainReadablePaths(cwd, extra = []) {
  const worktreeRoot = gitText(["rev-parse", "--show-toplevel"], cwd);
  const goEnvironment = run("go", ["env", "GOMODCACHE", "GOPATH", "GOROOT"], {
    cwd: repo,
    env: {
      PATH: safeCommandPath,
      HOME: process.env.HOME,
      GOTOOLCHAIN: "local",
      GOWORK: "off",
    },
  })
    .stdout.trim()
    .split("\n");
  const [goModCache, , goRoot] = goEnvironment;
  return {
    goModCache,
    goRoot,
    worktreeRoot,
    readable: [
      cwd,
      worktreeRoot,
      join(repo, ".git"),
      join(repo, "web", "node_modules"),
      goModCache,
      goRoot,
      nodeBinary,
      npmRoot,
      "/System",
      "/usr",
      "/bin",
      "/sbin",
      "/opt/homebrew",
      "/Library/Developer",
      "/Applications/Xcode.app",
      "/private/etc",
      "/private/var/db",
      "/dev",
      ...extra,
    ].filter((path) => path && existsSync(path)),
  };
}

function resolveAppleToolchainEnvironment(cwd) {
  if (appleToolchainEnvironment) return appleToolchainEnvironment;
  const lookup = (args) => run("/usr/bin/xcrun", args, { cwd }).stdout.trim();
  appleToolchainEnvironment = {
    CC: lookup(["--find", "clang"]),
    CXX: lookup(["--find", "clang++"]),
    SDKROOT: lookup(["--show-sdk-path"]),
  };
  for (const [name, path] of Object.entries(appleToolchainEnvironment)) {
    if (!path || !existsSync(path)) {
      fail(`Could not resolve the Apple toolchain path for ${name}`);
    }
  }
  return appleToolchainEnvironment;
}

function checkSandbox(cwd, checkRoot, writableRoot) {
  if (process.platform !== "darwin") {
    fail(
      `No supported no-network check sandbox is configured for ${process.platform}`,
    );
  }
  const { goModCache, goRoot, readable, worktreeRoot } = toolchainReadablePaths(
    cwd,
    [checkRoot],
  );
  const filters = readable
    .map((path) => `(subpath ${seatbeltString(realpathSync(path))})`)
    .join(" ");
  const userHome = process.env.HOME || "/nonexistent";
  const gitMetadata = [
    join(realpathSync(worktreeRoot), ".git"),
    join(realpathSync(repo), ".git"),
  ];
  const writePaths = [checkRoot, writableRoot]
    .filter(Boolean)
    .map((path) => `(subpath ${seatbeltString(realpathSync(path))})`)
    .join(" ");
  const profile = [
    "(version 1)",
    "(allow default)",
    "(deny network*)",
    '(allow network-inbound (local ip "localhost:*"))',
    '(allow network-outbound (remote ip "localhost:*"))',
    denyReadDataExcept(userHome, readable),
    denyReadDataExcept(swarmHome, [worktreeRoot, cwd, checkRoot]),
    "(deny file-write*)",
    `(allow file-read* ${filters})`,
    `(allow file-write* (literal "/dev/null") ${writePaths})`,
    ...gitMetadata.map(
      (path) =>
        `(deny file-write* (literal ${seatbeltString(path)}) (subpath ${seatbeltString(path)}))`,
    ),
    ...processIsolationRules(),
  ].join("\n");
  const home = join(checkRoot, "home");
  const temp = join(checkRoot, "tmp");
  const goCache = join(checkRoot, "go-cache");
  const goPath = join(checkRoot, "go-path");
  const npmCache = join(checkRoot, "npm-cache");
  for (const path of [home, temp, goCache, goPath, npmCache]) {
    mkdirSync(path, { recursive: true });
  }
  const env = {
    PATH: safeCommandPath,
    HOME: home,
    USER: process.env.USER || "nagare-swarm",
    LOGNAME: process.env.LOGNAME || process.env.USER || "nagare-swarm",
    SHELL: "/bin/sh",
    TMPDIR: temp,
    LANG: process.env.LANG || "C.UTF-8",
    LC_ALL: process.env.LC_ALL || "",
    TERM: process.env.TERM || "dumb",
    CI: "true",
    NO_COLOR: "1",
    GOCACHE: goCache,
    GOMODCACHE: goModCache,
    GOPATH: goPath,
    GOROOT: goRoot,
    npm_config_cache: npmCache,
    NPM_CONFIG_USERCONFIG: join(home, ".npmrc"),
    NEXT_TELEMETRY_DISABLED: "1",
    xcrun_nocache: "1",
    ...resolveAppleToolchainEnvironment(cwd),
  };
  return {
    command: "/usr/bin/sandbox-exec",
    args: ["-p", profile, "/bin/sh", "-c"],
    env,
  };
}

function changeFingerprint(cwd) {
  const hash = createHash("sha256");
  for (const flags of [[], ["--cached"]]) {
    hash.update(
      git(
        [
          "diff",
          "--no-ext-diff",
          "--no-textconv",
          "--binary",
          ...flags,
          "HEAD",
          "--",
        ],
        cwd,
      ).stdout,
    );
  }
  for (const path of changedPaths(cwd).sort()) {
    const absolute = join(cwd, path);
    const metadata = checkedFile(cwd, path)
      ? [path, lstatSync(absolute).mode, sha256File(absolute)]
      : [path, null];
    hash.update(JSON.stringify(metadata));
  }
  return hash.digest("hex");
}

async function runCheck(command, cwd, allowFailure = false) {
  log(`sandboxed check: ${command}`);
  let writableRoot = cwd;
  const directoryPrefix = command.match(/^cd ([A-Za-z0-9._/-]+) && /);
  if (directoryPrefix) {
    if (!isSafeRelativePath(directoryPrefix[1])) {
      fail(`Check uses an unsafe working directory: ${command}`);
    }
    const target = join(cwd, directoryPrefix[1]);
    writableRoot = existsSync(target) ? realpathSync(target) : null;
    if (writableRoot && !isWithin(writableRoot, realpathSync(cwd))) {
      fail(`Check working directory is outside its worktree: ${target}`);
    }
  }
  const checkRootParent = join(swarmHome, "check-tmp");
  mkdirSync(checkRootParent, { recursive: true });
  const expectedHead = gitText(["rev-parse", "HEAD"], cwd);
  const before = changeFingerprint(cwd);
  const checkRoot = registerTemporaryRoot(checkRootParent, "check-");
  let code;
  let outputTail = "";
  try {
    const sandbox = checkSandbox(cwd, checkRoot, writableRoot);
    code = await new Promise((resolvePromise, rejectPromise) => {
      const child = spawnManaged(sandbox.command, [...sandbox.args, command], {
        cwd,
        env: sandbox.env,
        stdio: ["ignore", "pipe", "pipe"],
      });
      child.stdout.on("data", (chunk) => {
        outputTail = appendOutputTail(outputTail, chunk);
      });
      child.stderr.on("data", (chunk) => {
        outputTail = appendOutputTail(outputTail, chunk);
      });
      child.stdout.pipe(process.stdout, { end: false });
      child.stderr.pipe(process.stderr, { end: false });
      let settled = false;
      let childExitCode;
      let cleanupPromise = Promise.resolve();
      child.on("error", async (error) => {
        if (settled) return;
        settled = true;
        try {
          await stopChildGroup(child.pid);
        } catch (cleanupError) {
          error.cause = cleanupError;
        }
        rejectPromise(error);
      });
      child.on("exit", (exitCode) => {
        if (settled) return;
        childExitCode = exitCode;
        cleanupPromise = stopChildGroup(child.pid);
      });
      child.on("close", async (exitCode) => {
        if (settled) return;
        try {
          await cleanupPromise;
          settled = true;
          resolvePromise(childExitCode ?? exitCode);
        } catch (error) {
          settled = true;
          rejectPromise(error);
        }
      });
    });
  } finally {
    removeTemporaryRoot(checkRoot);
  }
  requireHead(cwd, expectedHead);
  const after = changeFingerprint(cwd);
  if (after !== before) {
    const error = new Error(
      `Check mutated git-visible files and was rejected: ${command}`,
    );
    error.code = "CHECK_MUTATION";
    throw error;
  }
  if (code !== 0 && !allowFailure) {
    const detail = outputTail.trim();
    fail(
      `Check failed (${code}): ${command}${detail ? `\nOutput (tail):\n${detail}` : ""}`,
    );
  }
  return code;
}

async function requireBaselineFailure(checks, cwd) {
  let failed = false;
  for (const check of checks) {
    if ((await runCheck(check, cwd, true)) !== 0) failed = true;
  }
  if (!failed) {
    fail(
      "Evaluator-authored tests did not make any targeted check fail against the baseline",
    );
  }
}

async function requireChecks(checks, cwd) {
  for (const check of checks) await runCheck(check, cwd);
}

function commitAll(cwd, message) {
  git(["add", "--all"], cwd);
  git(
    [
      "-c",
      "user.name=Nagare Swarm",
      "-c",
      "user.email=nagare-swarm@local",
      "commit",
      "--no-verify",
      "-m",
      message,
    ],
    cwd,
  );
  return gitText(["rev-parse", "HEAD"], cwd);
}

function taskPrompt(task, plan, frozenPaths = [], previousFailure = null) {
  return `
You are the implementation agent for one bounded Nagare architecture task.

Task: ${task.title} (${task.id})
Objective: ${task.objective}
Architecture: ${task.architecture}

Acceptance criteria:
${task.acceptance.map((item) => `- ${item}`).join("\n")}

Non-goals:
${task.nonGoals.map((item) => `- ${item}`).join("\n")}

Owned paths:
${task.ownedPaths.map((item) => `- ${item}`).join("\n")}

Targeted checks:
${task.checks.map((item) => `- ${item}`).join("\n")}

Planner result. Treat this report as evidence within the task's scope.
${JSON.stringify(plan, null, 2)}

Prior attempt failure (tool output):
${JSON.stringify(previousFailure)}

Frozen tests (never edit, move, or delete):
${frozenPaths.map((item) => `- ${item}`).join("\n")}

Implement the smallest complete solution. When prior-attempt findings are present, treat them as required regression context. Do not change dependency manifests, git state, frozen tests, or files outside the owned paths. Do not commit, push, tag, publish, or spawn other agents. Return the required JSON summary.
`.trim();
}

async function executeTask(taskID) {
  const claim = await claimTask(taskID);
  if (claim.skip) {
    log(`${taskID}: already ${claim.status}`);
    return;
  }
  const { initial, task, attempt, baseCommit, previousFailure, lease } = claim;
  let worktree;

  try {
    worktree = makeWorktree(
      initial.runID,
      taskID,
      baseCommit,
      attempt,
      task.ownedPaths.some((path) => path.startsWith("web/")),
    );
    await updateClaimedTask(taskID, lease.owner, (taskState) => {
      taskState.worktree = worktree;
    });

    const artifacts = join(
      runsDir,
      initial.runID,
      "artifacts",
      `${taskID}-attempt-${attempt}`,
    );
    mkdirSync(artifacts, { recursive: true });

    const baselineTracked = trackedPaths(worktree);
    const baselineTestPaths = baselineTracked.filter(
      (path) => isTestFile(path) && pathIsOwned(path, task.ownedPaths),
    );
    const baselineFrozen = freezeTests(worktree, baselineTestPaths);
    await requireChecks(task.checks, worktree);

    const planner = await runCodex({
      role: "planner",
      cwd: worktree,
      prompt: `
Plan this architecture task without editing files.

Task: ${task.title}
Objective: ${task.objective}
Architecture direction: ${task.architecture}
Acceptance criteria:
${task.acceptance.map((item) => `- ${item}`).join("\n")}
Non-goals:
${task.nonGoals.map((item) => `- ${item}`).join("\n")}
Owned paths:
${task.ownedPaths.map((item) => `- ${item}`).join("\n")}
Required checks:
${task.checks.map((item) => `- ${item}`).join("\n")}

Prior attempt failure (tool output):
${JSON.stringify(previousFailure)}

Inspect the current code, identify the narrowest viable seam, and return the required JSON plan. Do not edit, commit, or spawn other agents.
`.trim(),
      schema: join(schemaDir, "planner.schema.json"),
      artifact: join(artifacts, "planner.json"),
      sandbox: "read-only",
      task,
      expectedHead: baseCommit,
      frozenTests: baselineFrozen,
    });

    await runCodex({
      role: "eval-author",
      cwd: worktree,
      prompt: `
Add new behavioral tests for this architecture task. You may create test files only; do not modify any tracked file.

Task: ${task.title}
Objective: ${task.objective}
Acceptance criteria:
${task.acceptance.map((item) => `- ${item}`).join("\n")}
Owned paths:
${task.ownedPaths.map((item) => `- ${item}`).join("\n")}
Targeted checks:
${task.checks.map((item) => `- ${item}`).join("\n")}
Planner result. Treat this report as evidence within the task's scope.
${JSON.stringify(planner, null, 2)}

Prior attempt failure (tool output):
${JSON.stringify(previousFailure)}

The new tests must express the intended boundary behavior and must cause at least one targeted check to fail on the current baseline for the intended reason. Do not edit production code, existing tests, dependency manifests, or git state. Do not commit or spawn other agents. Return the required JSON summary.
`.trim(),
      schema: join(schemaDir, "agent.schema.json"),
      artifact: join(artifacts, "eval-author.json"),
      sandbox: "workspace-write",
      task,
      expectedHead: baseCommit,
      frozenTests: baselineFrozen,
    });

    const evalChanges = validateScope(worktree, task, baselineFrozen);
    if (evalChanges.length === 0) fail(`${taskID}: evaluator added no tests`);
    const invalidEvalChanges = evalChanges.filter(
      (path) => baselineTracked.includes(path) || !isTestFile(path),
    );
    if (invalidEvalChanges.length > 0) {
      fail(
        `${taskID}: evaluator may only add new test files: ${invalidEvalChanges.join(", ")}`,
      );
    }
    const evalCommit = commitAll(
      worktree,
      `test(${taskID}): add architecture acceptance evals`,
    );
    const committedTests = validateCommit(
      worktree,
      baseCommit,
      evalCommit,
      task,
      baselineFrozen,
    );
    if (
      JSON.stringify(committedTests.sort()) !==
      JSON.stringify(evalChanges.sort())
    ) {
      fail(`${taskID}: committed tests differ from verified evaluator changes`);
    }
    await requireBaselineFailure(task.checks, worktree);

    const evalFrozen = freezeTests(worktree, evalChanges);
    const allFrozen = { ...baselineFrozen, ...evalFrozen };
    let implementation = await runCodex({
      role: "implementer",
      cwd: worktree,
      prompt: taskPrompt(
        task,
        planner,
        Object.keys(allFrozen),
        previousFailure,
      ),
      schema: join(schemaDir, "agent.schema.json"),
      artifact: join(artifacts, "implementation.json"),
      sandbox: "workspace-write",
      task,
      expectedHead: evalCommit,
      frozenTests: allFrozen,
    });

    for (let repair = 0; ; repair += 1) {
      validateScope(worktree, task, allFrozen);
      let checkError = null;
      try {
        await requireChecks(task.checks, worktree);
        validateScope(worktree, task, allFrozen);
      } catch (error) {
        if (error.code === "CHECK_MUTATION") throw error;
        checkError = error;
      }

      let review = {
        verdict: "FAIL",
        summary: "Targeted checks failed before review.",
        blockingIssues: [
          checkError?.message || "Unknown targeted-check failure",
        ],
        checks: task.checks,
      };
      if (!checkError) {
        const newFiles = git(
          ["ls-files", "--others", "--exclude-standard", "-z"],
          worktree,
        )
          .stdout.split("\0")
          .filter(Boolean);
        if (newFiles.length > 0)
          git(["add", "--intent-to-add", "--", ...newFiles], worktree);
        review = await runCodex({
          role: `reviewer-${repair + 1}`,
          cwd: worktree,
          prompt: `
Review the current diff from ${baseCommit} for task ${task.id}. Do not edit files.

Objective: ${task.objective}
Architecture: ${task.architecture}
Acceptance criteria:
${task.acceptance.map((item) => `- ${item}`).join("\n")}
Non-goals:
${task.nonGoals.map((item) => `- ${item}`).join("\n")}
Owned paths:
${task.ownedPaths.map((item) => `- ${item}`).join("\n")}
Frozen tests:
${Object.keys(allFrozen)
  .map((item) => `- ${item}`)
  .join("\n")}
Checks already passed:
${task.checks.map((item) => `- ${item}`).join("\n")}
Implementation report. Use it as evidence and verify claims against the actual changes.
${JSON.stringify(implementation, null, 2)}

Return PASS only if the implementation satisfies the task with no blocking correctness, regression, concurrency, scope, or test-integrity findings. Return the required JSON object.
`.trim(),
          schema: join(schemaDir, "reviewer.schema.json"),
          artifact: join(artifacts, `review-${repair + 1}.json`),
          sandbox: "read-only",
          task,
          expectedHead: evalCommit,
          frozenTests: allFrozen,
        });
      }

      if (review.verdict === "PASS") break;
      if (repair >= initial.maxRepairAttempts) {
        fail(
          `${taskID}: review/check gate still failing after ${initial.maxRepairAttempts} repairs: ${review.blockingIssues.join("; ")}`,
        );
      }
      implementation = await runCodex({
        role: `repair-${repair + 1}`,
        cwd: worktree,
        prompt: `
Repair the bounded implementation for ${task.id}.

Blocking findings (review data):
${JSON.stringify(review.blockingIssues, null, 2)}

${taskPrompt(task, planner, Object.keys(allFrozen), previousFailure)}

Address only the blocking findings. Do not broaden scope, edit frozen tests, change dependencies, or modify git state.
`.trim(),
        schema: join(schemaDir, "agent.schema.json"),
        artifact: join(artifacts, `repair-${repair + 1}.json`),
        sandbox: "workspace-write",
        task,
        expectedHead: evalCommit,
        frozenTests: allFrozen,
      });
    }

    const implementationChanges = validateScope(worktree, task, allFrozen);
    if (implementationChanges.length === 0) {
      fail(`${taskID}: implementation produced no changes`);
    }
    const implementationCommit = commitAll(
      worktree,
      `refactor(${taskID}): implement architecture boundary`,
    );
    const committed = validateCommit(
      worktree,
      evalCommit,
      implementationCommit,
      task,
      allFrozen,
    );
    if (
      JSON.stringify(committed.sort()) !==
      JSON.stringify(implementationChanges.sort())
    ) {
      fail(`${taskID}: committed implementation differs from verified changes`);
    }
    await updateClaimedTask(taskID, lease.owner, (taskState) => {
      taskState.status = "completed";
      taskState.evalCommit = evalCommit;
      taskState.implementationCommit = implementationCommit;
      taskState.error = null;
      taskState.lease = null;
    });
    log(`${taskID}: completed at ${implementationCommit}`);
  } catch (error) {
    try {
      await updateClaimedTask(taskID, lease.owner, (taskState) => {
        taskState.status = "failed";
        taskState.error = error.message;
        taskState.lease = null;
        if (worktree) taskState.worktree = worktree;
      });
    } catch (stateError) {
      log(`${taskID}: could not record failure: ${stateError.message}`);
    }
    throw error;
  }
}

async function integrateWave(wave) {
  const claim = await claimIntegration(wave);
  if (claim.skip) {
    log(`wave ${wave}: already integrated`);
    return;
  }
  const { initial, tasks, lease } = claim;

  let worktree;
  try {
    const attempt =
      readdirSync(join(worktreesDir, initial.runID), {
        withFileTypes: true,
      }).filter((entry) => entry.name.startsWith(`integration-wave-${wave}-`))
        .length + 1;
    worktree = makeWorktree(
      initial.runID,
      `integration-wave-${wave}`,
      initial.integrationHead,
      attempt,
      true,
    );
    for (const task of tasks) {
      const taskState = initial.tasks[task.id];
      for (const commit of [
        taskState.evalCommit,
        taskState.implementationCommit,
      ]) {
        log(`wave ${wave}: cherry-picking ${task.id} ${commit}`);
        git(["cherry-pick", commit], worktree);
      }
    }
    git(["diff", "--check", `${initial.integrationHead}..HEAD`], worktree);
    await requireChecks(initial.globalChecks, worktree);
    if (changedPaths(worktree).length > 0) {
      fail(`wave ${wave}: checks left git-visible integration changes`);
    }
    const head = gitText(["rev-parse", "HEAD"], worktree);
    await updateClaimedIntegration(wave, lease.owner, (state) => {
      state.integrationHead = head;
      state.integratedWaves.push(wave);
      state.integratedWaves.sort((a, b) => a - b);
      for (const task of tasks) state.tasks[task.id].status = "integrated";
      state.lastIntegrationWorktree = worktree;
      state.integrationError = null;
      delete state.integrationLeases[wave];
    });
    log(`wave ${wave}: integrated at ${head}`);
  } catch (error) {
    try {
      await updateClaimedIntegration(wave, lease.owner, (state) => {
        state.integrationError = {
          wave,
          worktree,
          message: error.message,
        };
        delete state.integrationLeases[wave];
      });
    } catch (stateError) {
      log(`wave ${wave}: could not record failure: ${stateError.message}`);
    }
    throw error;
  }
  for (const task of tasks) {
    pruneIntegratedWorktree(initial.runID, initial.tasks[task.id].worktree);
  }
  pruneIntegratedWorktree(initial.runID, initial.lastIntegrationWorktree);
}

async function finalize() {
  const claim = await claimFinalization();
  if (claim.skip) {
    log(`Already finalized at ${claim.branch}`);
    return;
  }
  const { initial, lease } = claim;
  const branch = `codex/architecture-swarm-${initial.runID.toLowerCase()}`;
  try {
    const existing = git(
      ["rev-parse", "--verify", `refs/heads/${branch}`],
      repo,
      {
        allowFailure: true,
      },
    );
    if (existing.status === 0) {
      if (existing.stdout.trim() !== initial.integrationHead) {
        fail(`Local branch ${branch} already exists at a different commit`);
      }
    } else {
      git(["branch", branch, initial.integrationHead]);
    }
    await updateState((state) => {
      if (state.finalizeLease?.owner !== lease.owner) {
        fail("finalize: lease ownership was lost");
      }
      state.status = "completed";
      state.branch = branch;
      state.completedAt = new Date().toISOString();
      state.finalizeLease = null;
    });
  } catch (error) {
    try {
      await updateState((state) => {
        if (state.finalizeLease?.owner === lease.owner)
          state.finalizeLease = null;
      });
    } catch (stateError) {
      log(`finalize: could not clear lease: ${stateError.message}`);
    }
    throw error;
  }
  log(`Finalized local branch ${branch} at ${initial.integrationHead}`);
  log(
    "No push, pull request, tag, deployment, or primary-checkout change occurred.",
  );
}

function status() {
  if (!existsSync(activeRunPath)) {
    process.stdout.write(
      `${JSON.stringify({ status: "idle", activeRun: null }, null, 2)}\n`,
    );
    return;
  }
  const state = readState();
  process.stdout.write(
    `${JSON.stringify(
      {
        runID: state.runID,
        status: state.status,
        baseCommit: state.baseCommit,
        integrationHead: state.integrationHead,
        integratedWaves: state.integratedWaves,
        branch: state.branch,
        tasks: state.tasks,
        integrationError: state.integrationError || null,
      },
      null,
      2,
    )}\n`,
  );
}

async function main() {
  const [command, argument, ...flags] = process.argv.slice(2);
  if (command === "supervise-child") {
    superviseChild(argument, flags);
    return;
  }
  process.once("SIGTERM", () => {
    void stopRunner("SIGTERM");
  });
  process.once("SIGINT", () => {
    void stopRunner("SIGINT");
  });
  switch (command) {
    case "validate": {
      const backlog = validateRuntime();
      if (argument === "--ready" || flags.includes("--ready")) preflightReady();
      log(
        `Validated ${backlog.tasks.length} tasks across ${new Set(backlog.tasks.map((task) => task.wave)).size} waves`,
      );
      break;
    }
    case "create-manifest":
      createManifest(argument);
      break;
    case "sandbox-smoke":
      await runCheck("git diff --check", repo);
      {
        const marker = "nagare-check-output-smoke";
        let captured = false;
        try {
          await runCheck(`printf '${marker}\\n' >&2; exit 7`, repo);
        } catch (error) {
          if (!error.message.includes(marker)) throw error;
          captured = true;
        }
        if (!captured) {
          fail("Failed checks do not preserve their diagnostic output");
        }
        const boundedOutput = appendOutputTail(
          "discarded-prefix",
          "x".repeat(maxCheckFailureOutput + 1),
        );
        if (
          boundedOutput.length !== maxCheckFailureOutput ||
          !boundedOutput.endsWith("x")
        ) {
          fail("Failed check output is not bounded to its configured tail");
        }
        const merged = mergeFailureContext(
          "earlier failure marker".repeat(maxFailureContext),
          "latest failure marker",
        );
        if (
          merged.length > maxFailureContext ||
          !merged.includes("latest failure marker") ||
          !merged.includes("earlier failure marker")
        ) {
          fail("Retry context did not preserve cumulative failure evidence");
        }
        const retryStatePath = join(swarmHome, "retry-context-smoke.json");
        try {
          writeJSONAtomic(retryStatePath, {
            status: "failed",
            attempts: 1,
            error: "first persisted failure",
            previousFailure: null,
            lease: null,
          });
          const firstRetry = readJSON(retryStatePath);
          beginTaskAttempt(firstRetry, "base-one", { owner: "first" });
          firstRetry.status = "failed";
          firstRetry.error = "second persisted failure";
          writeJSONAtomic(retryStatePath, firstRetry);
          const secondRetry = readJSON(retryStatePath);
          const retry = beginTaskAttempt(secondRetry, "base-two", {
            owner: "second",
          });
          if (
            secondRetry.attempts !== 3 ||
            secondRetry.error !== null ||
            !retry.previousFailure.includes("second persisted failure") ||
            !retry.previousFailure.includes("first persisted failure")
          ) {
            fail(
              "Persisted retries did not retain cumulative failure evidence",
            );
          }
        } finally {
          rmSync(retryStatePath, { force: true });
        }
      }
      await runCheck("! ps -p 1 >/dev/null 2>&1", repo);
      if (
        process.env.HOME &&
        existsSync(join(process.env.HOME, ".codex", "auth.json"))
      ) {
        await runCheck(
          `! head -c 1 ${shellString(join(process.env.HOME, ".codex", "auth.json"))} >/dev/null 2>&1`,
          repo,
        );
      }
      if (
        process.env.HOME &&
        existsSync(join(process.env.HOME, ".zsh_history"))
      ) {
        await runCheck(
          `! head -c 1 ${shellString(join(process.env.HOME, ".zsh_history"))} >/dev/null 2>&1`,
          repo,
        );
      }
      if (existsSync(join(swarmHome, "api-key"))) {
        await runCheck(
          `! head -c 1 ${shellString(join(swarmHome, "api-key"))} >/dev/null 2>&1`,
          repo,
        );
      }
      if (process.env.SWARM_EXPECT_CLIPBOARD_SECRET === "1") {
        await runCheck("! pbpaste >/dev/null 2>&1", repo);
      }
      {
        const daemonPIDPath = join(swarmHome, "nagare.pid");
        if (existsSync(daemonPIDPath)) {
          const daemonPID = Number.parseInt(
            readFileSync(daemonPIDPath, "utf8").trim(),
            10,
          );
          if (processIsAlive(daemonPID)) {
            await runCheck(`! kill -0 ${daemonPID} >/dev/null 2>&1`, repo);
          }
        }
      }
      {
        const shellSmokeRoot = mkdtempSync(
          "/private/tmp/nagare-swarm-shell-smoke-",
        );
        try {
          writeAgentShellProfile(shellSmokeRoot);
          const shellEnvironment = {
            ...process.env,
            HOME: shellSmokeRoot,
            ZDOTDIR: shellSmokeRoot,
            PATH: safeCommandPath,
          };
          const expectedGo = run("/usr/bin/which", ["go"], {
            env: shellEnvironment,
          }).stdout.trim();
          const observedGo = run("/bin/zsh", ["-lc", "command -v go"], {
            env: shellEnvironment,
          }).stdout.trim();
          if (observedGo !== expectedGo) {
            fail(
              `Agent login shell selected ${observedGo} instead of ${expectedGo}`,
            );
          }
        } finally {
          rmSync(shellSmokeRoot, { recursive: true, force: true });
        }
      }
      {
        mkdirSync(worktreesDir, { recursive: true });
        const nestedWorktree = join(
          worktreesDir,
          `.sandbox-smoke-${process.pid}-${randomUUID()}`,
        );
        try {
          git(["worktree", "add", "--detach", nestedWorktree, "HEAD"], repo);
          registerWorktree(nestedWorktree);
          const trackedPath = "web/src/app/dags/page.tsx";
          const trackedAbsolute = join(nestedWorktree, trackedPath);
          writeFileSync(
            trackedAbsolute,
            `${readFileSync(trackedAbsolute, "utf8")}\n`,
          );
          const observedPaths = changedPaths(nestedWorktree);
          if (observedPaths.length !== 1 || observedPaths[0] !== trackedPath) {
            fail(
              `Git scope parser returned ${JSON.stringify(observedPaths)} instead of ${trackedPath}`,
            );
          }
          await runCheck("cd web && test -r ../package.json", nestedWorktree);
        } finally {
          if (existsSync(nestedWorktree)) {
            git(["worktree", "remove", "--force", nestedWorktree], repo);
          }
          git(["worktree", "prune"], repo);
        }
      }
      {
        const descendantMarker = join(
          repo,
          `.nagare-swarm-descendant-smoke-${process.pid}`,
        );
        if (existsSync(descendantMarker)) {
          fail(`Descendant smoke marker already exists: ${descendantMarker}`);
        }
        try {
          await runCheck(
            `(sleep 1; touch ${shellString(descendantMarker)}) &`,
            repo,
          );
          await new Promise((resolvePromise) =>
            setTimeout(resolvePromise, 1_250),
          );
          if (existsSync(descendantMarker)) {
            fail(
              "A sandboxed background descendant escaped process-group cleanup",
            );
          }
        } finally {
          rmSync(descendantMarker, { force: true });
        }
      }
      await runCheck("CGO_ENABLED=1 go test ./internal/...", repo);
      await runCheck("cd web && npm run test:ci && npm run build", repo);
      log("Validated the no-network check sandbox");
      break;
    case "init-run":
      await initializeRun();
      break;
    case "prepare-trigger":
      await prepareTrigger();
      break;
    case "execute-task":
      if (!argument) fail("Usage: swarmctl.mjs execute-task <task-id>");
      await executeTask(argument);
      break;
    case "integrate-wave": {
      const wave = Number.parseInt(argument, 10);
      if (!Number.isInteger(wave)) {
        fail("Usage: swarmctl.mjs integrate-wave <wave-number>");
      }
      await integrateWave(wave);
      break;
    }
    case "finalize":
      await finalize();
      break;
    case "status":
      status();
      break;
    default:
      fail(
        "Usage: swarmctl.mjs <validate [--ready]|sandbox-smoke|create-manifest SHA|prepare-trigger|init-run|execute-task ID|integrate-wave N|finalize|status>",
      );
  }
}

main().catch((error) => {
  process.stderr.write(`[swarm] ERROR: ${error.stack || error.message}\n`);
  process.exitCode = 1;
});
