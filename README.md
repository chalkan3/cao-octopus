<h1 align="center">🐙 CAO Octopus</h1>

<p align="center">
  <strong>Session-safe orchestration and analytics for CAO agents.</strong><br>
  A Python-only MCP plugin for plans, delegated tasks, and execution snapshots.
</p>

<p align="center">
  <a href="https://github.com/chalkan3/cao-octopus/stargazers">
    <img alt="GitHub stars" src="https://img.shields.io/github/stars/chalkan3/cao-octopus?style=for-the-badge&logo=github">
  </a>
  <a href="https://github.com/chalkan3/cao-octopus/issues">
    <img alt="GitHub issues" src="https://img.shields.io/github/issues/chalkan3/cao-octopus?style=for-the-badge&logo=github">
  </a>
  <a href="https://github.com/chalkan3/cao-octopus/commits/main">
    <img alt="Latest commit" src="https://img.shields.io/github/last-commit/chalkan3/cao-octopus?style=for-the-badge&logo=git">
  </a>
  <img alt="Python 3.11+" src="https://img.shields.io/badge/python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white">
  <img alt="Managed with uv" src="https://img.shields.io/badge/project-uv-6E44FF?style=for-the-badge">
  <img alt="CAO 2.6.0" src="https://img.shields.io/badge/CAO-2.6.0-111827?style=for-the-badge">
  <img alt="Dolt and MySQL" src="https://img.shields.io/badge/storage-Dolt%20%7C%20MySQL-00758F?style=for-the-badge">
</p>

<p align="center">
  <a href="#overview">Overview</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#agent-profiles">Agent profiles</a> ·
  <a href="#tools">Tools</a> ·
  <a href="#security-and-scope">Security</a> ·
  <a href="#development">Development</a>
</p>

---

## Overview

CAO Octopus adds session-scoped plans and task lifecycle tools to the
[CLI Agent Orchestrator (CAO)](https://github.com/awslabs/cli-agent-orchestrator).
Supervisors can delegate work to developers without relying on task names
alone: each authorized worker receives the orchestrator's `session_id`
capability together with the task ID.

```mermaid
flowchart LR
    supervisor["CAO supervisor"] -->|"assign: task_id + session_id"| worker["CAO developer"]
    supervisor -->|"MCP tools"| plugin["cao-octopus"]
    worker -->|"MCP tools + same capability"| plugin
    plugin --> storage[("Dolt / MySQL")]
```

**Highlights**

- Python package managed with `uv`; no Rust subprocess bridge.
- Plans and tasks isolated by CAO session capability.
- Explicit, safe handoff of tasks between supervisor and workers.
- Idempotent analytics snapshots from persisted task states.
- Dolt/MySQL storage with migrations bundled in the package.

## Quick start

### Requirements

- Python **3.11+** and [`uv`](https://docs.astral.sh/uv/).
- CAO **2.6.0**, running `cao-server`.
- Dolt/MySQL reachable through `OCTOPUS_DATABASE_URL`.
- Install into the **same uv tool environment** as `cao-server`.

### Install from GitHub

```sh
uv tool install --reinstall cli-agent-orchestrator==2.6.0 \
  --with "cao-octopus @ git+https://github.com/chalkan3/cao-octopus.git"
```

For a local checkout, run this from the project root:

```sh
uv tool install --reinstall cli-agent-orchestrator==2.6.0 \
  --with-editable .
```

Restart `cao-server` after installing or changing the plugin. Reconnect the
CAO MCP client/session so it loads the registered tools.

## Configuration

The plugin creates its database tables and applies the packaged migrations
(001–009) on its first database connection. Migration 006 scopes plans, tasks,
and leases by session.

| Variable | Default | Purpose |
| --- | --- | --- |
| `OCTOPUS_DATABASE_URL` | `mysql://root@127.0.0.1:3306/octopus` | Dolt/MySQL connection string. |
| `OCTOPUS_MCP_TIMEOUT_SECONDS` | `15` | Per-call timeout; valid range is greater than 0 and at most 60 seconds. |
| `OCTOPUS_MIGRATIONS_DIR` | Packaged migrations | Optional override for the SQL migration directory. |

Install the package into the environment that runs CAO. Installing it into a
different Python environment will not register its entry point with the
server.

## Agent profiles

Both the supervisor that creates/assigns work and the developer that executes
it need the `cao-mcp-server` MCP surface and role-appropriate Octopus
instructions. The plugin also registers on `cao-ops-mcp-server`, but enabling
one server does not enable the other.

### 1. Find and inspect the profiles

The usual names are `code_supervisor` and `developer`; use your installation's
actual profile names if they differ:

```sh
cao profile list
cao profile show code_supervisor
cao profile show developer
```

Confirm that both profiles have `cao-mcp-server` enabled. Preserve their
existing role and tool restrictions; do not grant write tools to a read-only
profile.

### 2. Export complete profile sources

These examples use the local CAO API at port `9889`. Change `CAO_API_URL` if
your server uses another host or port. You will need `curl` and `jq`.

```sh
export CAO_API_URL="${CAO_API_URL:-http://127.0.0.1:9889}"

for profile in code_supervisor developer; do
  curl -fsS "$CAO_API_URL/agents/profiles/$profile/source" |
    jq -r '.content' > "$profile.md"
  cp "$profile.md" "$profile.md.bak"
done

${EDITOR:-vi} code_supervisor.md
${EDITOR:-vi} developer.md
```

The `GET /agents/profiles/{name}/source` endpoint returns the complete
Markdown profile, including YAML front matter. Keep the existing content and
append the matching role-specific block below. The
`PUT /agents/profiles/{name}` endpoint **replaces the full profile**, so never
submit only the added instructions.

### 3. Supervisor instructions

Append this block to `code_supervisor.md` or the profile that creates
supervisors:

```text
## Octopus session handoff - supervisor

- Before creating or selecting a plan/task, call `octopus_status` and retain
  the exact `session_id` it returns.
- Pass that same `session_id` to every Octopus plan/task tool call.
- Store complete execution instructions and the expected result in the task's
  JSON `payload`.
- In the initial CAO `assign`/handoff message, include both the exact
  `task_id` and `session_id`. Never assign a worker with only a task ID.
- The worker must use that session capability for task get/list/claim/renew/
  transition calls. Do not claim a worker's task as the supervisor.
- After the plan's tasks reach their final states, call
  `octopus_analytics_ingest` with that plan's `session_id` and `plan_id`.
  Ingestion is safe to retry and does not invent scores.
- If the capability is missing or an Octopus call fails, stop and report it;
  do not assign or continue through another workflow.
- Treat `session_id` as a bearer capability. Share it only with the worker
  authorized for that task.
```

### 4. Developer instructions

Append this block to `developer.md` or the profile used by assigned workers:

```text
## Octopus session handoff - developer

- An Octopus assignment must include both `task_id` and the supervisor's
  `session_id`.
- Before editing files or doing task work, call `octopus_task_get` with both
  values, read its `payload`, and claim the task in that same session.
- Pass the exact same `session_id` to every task list/get/claim/renew/
  transition call.
- Do not call `octopus_status` and substitute the worker's own session for
  the supervisor-provided capability.
- If the assignment has no `session_id`, do not start work or edit files.
  Ask the supervisor to resend the assignment with the capability.
- Do not fabricate analytics. Complete the task transition with its actual
  result; the supervisor ingests the plan after the workers finish.
- If an Octopus call fails, stop and report the error. Treat the capability
  as secret and do not share it outside the authorized worker chain.
```

The task read calls look like this:

```text
octopus_task_get(id="<task_id>", session_id="<session_id>")
octopus_task_list(session_id="<session_id>")
```

The JSON `payload` returned by `octopus_task_get` is the durable source of
execution instructions. Do not use a separate task file as the source of
truth.

### 5. Validate, save, and verify

Validate both complete profile files before replacing either server copy:

```bash
set -euo pipefail

for profile in code_supervisor developer; do
  jq -Rs '{content: .}' < "$profile.md" |
    curl -fsS -X POST "$CAO_API_URL/agents/profiles/validate" \
      -H 'Content-Type: application/json' --data-binary @- |
    jq -e '.valid == true' > /dev/null
done
```

After validation succeeds, save the profiles:

```sh
for profile in code_supervisor developer; do
  jq -Rs '{content: .}' < "$profile.md" |
    curl -fsS -X PUT "$CAO_API_URL/agents/profiles/$profile" \
      -H 'Content-Type: application/json' --data-binary @-
done
```

Confirm the updated prompt and MCP configuration are served:

```sh
for profile in code_supervisor developer; do
  curl -fsS "$CAO_API_URL/agents/profiles/$profile" |
    jq '{name, mcpServers, has_session_rules:
      (.system_prompt | contains("session_id"))}'
done
```

Prompt changes apply to **new agents**; running agents keep their original
instructions. Start a new agent/session or reassign the task to a new worker.
Changing `mcpServers` requires a new or reloaded agent/MCP client. Restart
`cao-server` when installing or changing plugin registration; prompt-only
changes do not require that restart.

## Tools

| Tool | What it does |
| --- | --- |
| `octopus_status` | Checks Octopus/Dolt health and returns the active root session's `session_id`. |
| `octopus_plan_get`, `octopus_plan_upsert` | Reads or compare-and-swap updates a session-scoped plan. |
| `octopus_task_list`, `octopus_task_get` | Lists or reads tasks in the supplied session. `task_get` includes the JSON payload. |
| `octopus_task_create` | Creates a task with a JSON payload (maximum 64 KiB). |
| `octopus_task_claim`, `octopus_task_renew`, `octopus_task_transition` | Claims, renews, and completes/fails a leased task. |
| `octopus_task_history`, `octopus_session_timeline` | Reads task lifecycle events or the scoped task timeline. |
| `octopus_analytics_ingest(session_id, plan_id)` | Explicitly snapshots persisted plan tasks into analytics; safe to repeat. |
| `octopus_analytics_log`, `octopus_analytics_outcomes` | Reads recorded runs and outcomes. |
| `octopus_analytics_asof`, `octopus_analytics_diff` | Reads supported analytics tables at a revision or compares revisions. |
| `octopus_hash` | Generates a SHA-256 digest for `content_hash` values. |

Plan/task calls require the supervisor's exact `session_id`. Pass it in the
initial `assign` message; task IDs alone do not identify a session.

### Analytics snapshots

Analytics records are separate from task records. The read tools remain empty
until a plan is explicitly ingested. After its tasks reach final states, the
supervisor calls:

```text
octopus_analytics_ingest(
  session_id="<session_id>",
  plan_id="<plan_id>"
)
```

The plugin reads the plan and task states from that session and idempotently
writes one run, one step per task, and outcomes for tasks in `succeeded` or
`dead` state. It does not create scores. Generated analytics IDs are opaque;
the global analytics readers do not expose task IDs, payloads, or the session
capability. Ingest again after state changes to refresh the snapshot.

## Security and scope

`octopus_status` resolves the active CAO terminal through CAO's API. Its
`session_id` is a bearer capability: an orchestrator may pass it to the
specific worker authorized to access that plan. Explicit plan/task calls use
the supplied capability and can continue after the originating terminal
finishes.

Plans, tasks, leases, task history, and task lookups are scoped by the
capability. Reusing a plan or task name in another session creates a separate
namespace. Task creation validates that its plan and every ancestor belong to
the same session and plan. Keep the capability private and share it only
through the authorized delegation chain.

## Development

From a development checkout:

```sh
uv sync --group dev
uv run pytest
uv build
```

## Verify the installation

In the CAO environment, verify the package entry point and import:

```sh
python -c 'from importlib.metadata import entry_points; print([e for e in entry_points(group="cao.plugins") if e.name == "octopus"])'
python -c 'import cao_octopus.plugin; print("plugin import ok")'
```

Then restart `cao-server`, confirm its log contains
`Loaded CAO plugin: octopus`, reconnect the MCP client/session, and check that
the tools above are listed. Call `octopus_status` and verify `ok: true`.

## Scope and limitations

The plugin exposes status, analytics, plans, task lifecycle, and hash tools.
Terminal and memory operations are unsupported. External mirror sync,
branch/merge operations, and other tools not listed above are not implemented.
Analytics snapshots must be ingested explicitly with
`octopus_analytics_ingest`.
