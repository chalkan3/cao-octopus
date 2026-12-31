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
  <a href="#features">Features</a> ·
  <a href="#architecture">Architecture</a> ·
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

- Python package managed with `uv`; the plugin connects directly to Dolt/MySQL
  and does not use a Rust subprocess bridge.
- Plans, tasks, task leases, and task history are scoped by a CAO session
  capability shared with authorized workers.
- GitPython-backed repository preparation, per-attempt worktrees, explicit-path
  commits, conflict checks, FIFO integration, and safe cleanup.
- Dolt-backed edit claims and optional exclusive file leases with TTLs and
  fencing tokens.
- Explicit, idempotent analytics snapshots from persisted task states.
- A GitHub installer that installs the plugin and configures existing CAO
  supervisor/developer profiles while preserving their other settings.

## Features

| Area | Capabilities |
| --- | --- |
| Plans and tasks | Session-scoped plans with version-based compare-and-swap; structured task payloads; content hashes; claim, renew, transition, history, and timeline operations. |
| CAO handoff | Resolve the current CAO terminal and working directory; pass the exact `session_id` capability to authorized workers; support CAO's native `assign`, `handoff`, and `send_message` flow. |
| Git repositories | Initialize a repository when needed; create an explicit baseline commit; create or recover a branch/worktree for each task attempt; inspect, commit explicit paths, and clean up only eligible worktrees. |
| Parallel edits | Register `edit_intents` claims against the task's base commit and file hash; report same-file/scope overlaps; optionally serialize exclusive edits with file leases and fencing tokens. Claims are advisory coordination, not locks. |
| Integration | Preview real Git merge conflicts without changing the target; maintain a repository-wide FIFO queue; serialize integration; reject dirty checkouts, active file leases, and conflicting merges. Optional pre-merge verification gate (`verify_cmd` / `verify_timeout_seconds` per plan) to catch semantic conflicts in clean merges. |
| Dolt state | Apply packaged schema migrations automatically; persist plans, tasks, worktrees, claims, leases, integration locks, and audit events; create explicit Dolt checkpoints when requested. |
| Analytics | Explicitly ingest a plan as an idempotent snapshot; read outcomes and supported tables at a revision or compare revisions. Ingestion does not invent scores. |
| Installation | Install from GitHub into the CAO `uv` tool environment; validate and update local profiles through the CAO API; preserve the original profile and create a private backup before changing it. |

Integration accepts worktrees containing only ignored files or generated Python
test caches (`__pycache__/*.pyc` and `.pytest_cache/`). It still rejects tracked
changes and other untracked files, reporting the paths that block integration.
Cleanup remains conservative and preserves worktrees containing any files.
The integration queue marks claims from failed or superseded task attempts and
missing or changed branches as ineligible. These claims remain visible for
diagnosis but do not block the next valid branch in FIFO order.

## Architecture

```mermaid
flowchart LR
    supervisor["CAO supervisor"] --> worker["CAO workers"]
    supervisor --> plugin["OctopusPlugin<br/>MCP tools"]
    worker --> plugin
    plugin --> session["CAO session resolver"]
    session --> caoapi["CAO terminal API"]
    plugin --> repo["Repository<br/>plans, tasks, claims"]
    repo --> db["Database<br/>aiomysql"]
    db --> dolt[("Dolt / MySQL")]
    plugin --> wt["GitPython worktree manager"]
    wt --> git["Git repository<br/>source code"]
    installer["install.sh + profile configurator"] --> profiles["CAO profile API"]
```

### Repository components

| Component | Responsibility |
| --- | --- |
| `pyproject.toml` | Package metadata, Python/runtime dependency declarations, CAO plugin entry point, build backend, and pytest configuration. |
| `uv.lock` | Resolved dependency versions for reproducible `uv` installs. |
| `src/cao_octopus/plugin.py` | Registers the Octopus MCP tools on CAO MCP surfaces, validates tool input, resolves session capabilities, and coordinates repository/task workflows. |
| `src/cao_octopus/repository.py` | Dolt/MySQL data-access layer for plans, tasks, leases, worktree records, edit claims, integration queues/locks, audit events, and analytics. Mutations use transactional or compare-and-set guards. |
| `src/cao_octopus/db.py` | Manages the aiomysql pool, starts/initializes local Dolt when available, creates the target database, applies migrations, and repairs legacy worktree schema. |
| `src/cao_octopus/session.py` | Resolves the CAO terminal's session incarnation and working directory through the CAO terminal API. |
| `src/cao_octopus/worktrees.py` | GitPython-backed repository initialization, path validation, worktree creation/inspection/cleanup, file and patch hashes, merge-conflict checks, and branch integration. |
| `src/cao_octopus/models.py` | Pydantic domain models for plans, tasks, leases, outcomes, and hash results. |
| `src/cao_octopus/errors.py` | Standardized success and error response envelopes for MCP operations. |
| `src/cao_octopus/migrations/` | Versioned SQL migrations `001` through `013`, bundled with the Python package and applied on connection. |
| `install.sh` | Installs the plugin into the CAO `uv` tool environment and invokes profile configuration. |
| `scripts/configure_profiles.py` | Preserves and validates full CAO profile documents, enables `cao-mcp-server` when missing, and adds managed Octopus instructions. |
| `tests/` | Covers MCP registration and workflows, repository/database behavior, real Git worktree and merge behavior, and installer/profile configuration. |

### Runtime stack

| Component | Role |
| --- | --- |
| Python 3.11+ and `uv` | Python runtime, package installation, dependency locking, and build/test commands. |
| CAO 2.6.0 | MCP plugin host, agent profiles, terminal/session API, task assignment, and worker messaging. |
| Dolt with MySQL protocol | Shared, versionable control-plane database; a compatible MySQL endpoint can be configured through the database URL. |
| `aiomysql` | Async database connection pool and SQL transport. |
| Git and GitPython | Source-code version control, isolated worktrees, explicit-path commits, and integration. |
| Pydantic | Validation and serialization for Octopus domain models. |

### Task execution flow

1. The supervisor obtains the CAO `session_id`, creates a versioned plan, and
   creates tasks with complete JSON payloads and `edit_intents` for code files.
2. The worker calls `octopus_task_start`. Octopus claims or resumes the task,
   ensures the repository exists, requires a baseline commit, prepares the
   attempt's worktree, and registers declared edit claims.
3. The worker edits only the returned worktree, tests the change, commits
   explicit paths through Octopus, and transitions the task with its actual
   result. For CAO `assign`, it sends its result through `send_message`.
4. The supervisor waits for CAO's inbox callback instead of polling, verifies
   the task state, then integrates eligible branches through the FIFO merge
   path. Analytics ingestion and Dolt checkpoints are explicit operations.

Git remains the source of truth for source code. Dolt is the control plane for
plans, task state, edit claims, file leases, coordination locks, audit events,
and analytics snapshots; a Dolt checkpoint does not replace a Git commit.

## Quick start

### Requirements

- Python **3.11+** and [`uv`](https://docs.astral.sh/uv/).
- CAO **2.6.0**, running `cao-server`.
- Git available on `PATH` for repository and worktree operations.
- Dolt/MySQL reachable through `OCTOPUS_DATABASE_URL`.
- Install into the **same uv tool environment** as `cao-server`.

### Install from GitHub

The automated installer installs the plugin into CAO's `uv` tool environment,
adds the Octopus instructions to the `code_supervisor` and `developer` profiles,
and enables `cao-mcp-server` if a profile does not have it configured. It
preserves the rest of each profile and saves a private backup before changing
it under `~/.cache/cao-octopus/profile-backups`. Start `cao-server` first so
the installer can update profiles through its local API:

```sh
curl -fsSL https://raw.githubusercontent.com/chalkan3/cao-octopus/main/install.sh | bash
```

Set `CAO_API_URL` on the `bash` side of the pipe if CAO listens elsewhere:

```sh
curl -fsSL https://raw.githubusercontent.com/chalkan3/cao-octopus/main/install.sh |
  CAO_API_URL=http://127.0.0.1:9889 bash
```

The installer does not restart the running CAO server. Restart it after
installation to load the plugin, then start new agents to load the updated
profiles. Existing agent sessions retain their original instructions.

To install without changing profiles, use the manual command:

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
(001–013) on its first database connection. Migration 006 scopes plans, tasks,
and task leases by session; migration 011 adds repository-wide file leases,
edit claims, integration locks, and append-only edit events.
Migration 012 repairs the worktree schema for databases created by older
plugin versions.
Coordination is shared by sessions using the same local repository root;
separate clones do not share file leases or an integration queue.

| Migration | Purpose |
| --- | --- |
| `001_control_plane` | Base control-plane and analytics schema, including legacy mirror tables. |
| `002_commit_intents` | Idempotency records for database mutations. |
| `003_attempt_groups` | Best-of attempt group metadata. |
| `004_sync_support` | Content hashes for synchronized steps. |
| `005_mirror_key_collation` | Binary-safe keys for mirrored data. |
| `006_session_workflow` | Session-scoped plans, tasks, leases, and task ancestry. |
| `007_task_payload` | Structured task payload storage. |
| `008_cao_outcome_metadata` | CAO session and agent metadata for outcomes. |
| `009_session_scoped_audit` | Session scope and indexing for audit events. |
| `010_worktrees` | Registered task worktrees and repository identity. |
| `011_edit_coordination` | File claims, exclusive leases, integration state, and append-only edit events. |
| `012_worktree_state` | Legacy worktree-state compatibility; startup repair also fills missing path-hash schema. |
| `013_verification_gate` | Adds `verify_cmd` and `verify_timeout_seconds` to plans; adds `verification_failed` task status. |

### Runtime environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `OCTOPUS_DATABASE_URL` | `mysql://root@127.0.0.1:3306/octopus` | Dolt/MySQL connection string. Takes precedence over `DATABASE_URL`. |
| `DATABASE_URL` | Unset | Fallback database connection string when `OCTOPUS_DATABASE_URL` is unset. |
| `OCTOPUS_DATA_DIR` | `/tmp/octopus-data` | Local Dolt data directory parent; the plugin uses its `octopus` subdirectory. |
| `OCTOPUS_MCP_TIMEOUT_SECONDS` | `15` | Plugin operation timeout; must be greater than 0 and at most 60 seconds. |
| `OCTOPUS_MIGRATIONS_DIR` | Packaged migrations | Optional override for the SQL migration directory. |
| `OCTOPUS_WORKTREE_ROOT` | System temporary directory | Optional parent directory for isolated task worktrees. |
| `CAO_API_HOST` | `127.0.0.1` | CAO API host used to resolve the active terminal session and working directory. |
| `CAO_API_PORT` | `9889` | CAO API port used by the plugin. |

### Verification gate

Plans can opt into an optional pre-merge verification gate. When `verify_cmd` is set on a plan, the FIFO integration path
runs the command inside a temporary scratch Git worktree built from the combined target+candidate state *before* the real
merge is applied. This catches semantic conflicts that a clean Git merge would miss (for example, two branches touching
different files but breaking a runtime contract such as cents vs. euros).

Configuration is done through `octopus_plan_upsert`:

- `verify_cmd` (optional shell command): command executed in the scratch worktree. Exit code 0 allows the merge to proceed;
  any non-zero exit code parks the task as `verification_failed` and aborts the merge. When omitted or empty, the gate is
  skipped and integration behaves exactly as before.
- `verify_timeout_seconds` (optional, default `300`, range 1–86400): maximum time the command may run. A timeout parks the
  task as `verification_failed` just like a non-zero exit code.

For example, one agent changes a pricing API to return cents, so a €49 order now returns `4900`. Another agent adds a
receipt in a different file and still treats that value as euros, producing a €4,900 receipt. Git sees no file conflict.
Set `verify_cmd` to `python -m unittest discover -p test_purchase.py`, with a purchase test that expects a €49 receipt.
When the API change is already in the target branch, the FIFO integration path tests it together with the receipt change
in the scratch worktree. The test fails, so the receipt branch is not merged.

Behavior:

1. After `git merge-tree` reports no conflicts, a detached scratch worktree is created from the combined state.
2. `verify_cmd` runs inside that worktree with the configured timeout.
3. The scratch worktree is always removed in a `finally` block, whether the gate passes, fails, or times out.
4. On exit code 0, the real merge proceeds and the task is marked `merged` as usual.
5. On non-zero exit code or timeout, the target branch is *not* advanced. The task is marked `verification_failed`, and the
   exit code, duration, and truncated stdout/stderr are persisted in `audit_events` so the worker or operator can inspect
   why the combined state failed.

The gate is exposed through the existing `octopus_plan_upsert` and `octopus_plan_get` tools; no new MCP tools are added.

### Installer environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `CAO_API_URL` | `http://127.0.0.1:9889` | CAO API base URL used by the profile configurator. |
| `CAO_API_TOKEN` | Unset | Optional bearer token for an authenticated CAO API. |
| `XDG_CACHE_HOME` | `~/.cache` | Cache root for private profile backups; backups are placed in `cao-octopus/profile-backups`. |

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
append the matching role-specific block below. Replace contradictory defaults
that tell the supervisor to track delegated work through files or to write
task-description files; Octopus task payloads and CAO inbox messages are the
source of truth. The
`PUT /agents/profiles/{name}` endpoint **replaces the full profile**, so never
submit only the added instructions.

### 3. Supervisor instructions

Append this block to `code_supervisor.md` or the profile that creates
supervisors:

```text
## Octopus session handoff - supervisor

- Before creating or selecting a plan/task, call `octopus_workspace_start` and
  retain its `session_id` and `repository_root`. By default it creates an empty
  initial commit if needed. Supply `paths` only for scaffold files that should
  enter that commit.
- Pass that same `session_id` to every Octopus plan/task tool call.
- Use `octopus_repository_prepare` for a separate initial commit operation when
  needed. Do not run shell Git; Octopus owns all Git
  initialization, commits, worktree creation, and integration.
- Pass JSON arrays and objects directly; do not JSON-encode them into strings.
  For a new plan, use `expected_version: 0`; for an update, use the exact
  current version returned by `octopus_plan_get`.
- Omit `content_hash` in plan upsert and task create calls; Octopus computes it
  from the submitted JSON. Do not retry with `expected_version: -1`.
- Create tasks only after `octopus_plan_upsert` succeeds. If a task call says
  the plan is missing, stop and resolve the plan error before assigning workers.
- Workers provision isolated checkouts through `octopus_task_start`; if an
  Octopus tool fails, stop and report it instead of falling back to Git.
- Store complete execution instructions and the expected result in the task's
  JSON `payload`.
- For code tasks, include an `edit_intents` array in the payload with each
  intended `file_path`, a narrow `scope`, and an `intent_summary`. These claims
  expose overlap early without serializing independent edits.
- In the initial CAO `assign`/handoff message, include both the exact
  `task_id` and `session_id`. Never assign a worker with only a task ID.
- For parallel work, use CAO's non-blocking `assign` and rely on the worker's
  CAO `send_message` callback. Do not run `sleep`, shell polling loops, repeated
  CAO status/result checks, or repeated Octopus task reads to wait. Let the
  supervisor turn become idle so CAO can deliver the worker's inbox message;
  then verify the task state once with `octopus_task_get`.
- For a single task that should block until completion, use CAO's `handoff`
  instead of emulating it with `assign` plus polling.
- The worker must use that session capability for task get/list/claim/renew/
  transition calls. Do not claim a worker's task as the supervisor.
- After the plan's tasks reach their final states, call
  `octopus_analytics_ingest` with that plan's `session_id` and `plan_id`.
  Ingestion is safe to retry and does not invent scores.
- Use `octopus_workflow_summary` to inspect task counts, recent tasks and
  worktrees, verification failures, and the repository integration queue.
- Integrate completed code tasks with `octopus_worktree_integrate`, which
  rechecks actual Git conflicts and FIFO order itself. Call
  `octopus_worktree_conflict_check` only when you need a separate preflight
  report. Stop on conflicts rather than merging around them. After the batch,
  record an explicit shared-state snapshot with `octopus_dolt_checkpoint`.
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
- Before inspecting or editing project files, call
  `octopus_task_start(session_id, task_id, owner)`. It claims/resumes the task
  and returns its payload, lease data, and worktree path in one call.
- Do not call task-get, task-claim, or worktree-create separately in the normal
  flow. Work only in the `worktree_path` returned by task-start.
- Pass the exact same `session_id` and owner to every task renew/transition call.
- Do not call `octopus_status` and substitute the worker's own session for
  the supervisor-provided capability.
- If the assignment has no `session_id`, do not start work or edit files.
  Ask the supervisor to resend the assignment with the capability.
- Do not fabricate analytics. Complete the task transition with its actual
  result; the supervisor ingests the plan after the workers finish.
- If `octopus_task_start` is missing from available MCP tools, stop immediately.
  Do not run shell commands (including `ls`), inspect directories, or edit
  the original checkout; report that the MCP server must be fixed/reloaded.
- If task-start fails for another reason, retry once with the same owner or
  inspect state using Octopus MCP tools only. Then stop and report the error.
- Do not run shell Git commands for repository or worktree management, commits,
  status, logs, or merges. After testing, use `octopus_worktree_commit` with
  explicit paths and a message; the supervisor integrates through Octopus MCP.
- Check other work on the same files with `octopus_edit_conflicts`. Acquire an
  `octopus_edit_lease_acquire` only when an edit truly must be exclusive; pass
  its token and fencing number to `octopus_worktree_commit`, then release it
  before completing the task.
- Complete the task transition with its actual result; the supervisor handles
  analytics and cleanup after tasks finish. Treat `session_id` as a capability
  and never share it outside the authorized worker chain.
- For a CAO `assign`, after commit and task transition, call CAO's
  `send_message` callback with the `task_id`, result, tests, and commit. Follow
  the profile's handoff protocol instead for a blocking CAO handoff; do not
  poll or sleep while waiting for the supervisor.
```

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

| Area | Tool | What it does |
| --- | --- | --- |
| Session and repository | `octopus_status` | Checks Octopus/Dolt health and returns the active root session's `session_id`. |
| Session and repository | `octopus_workspace_start` | Returns the CAO terminal directory and session capability; by default prepares an empty initial commit if needed. |
| Session and repository | `octopus_repository_prepare` | Initializes Git when needed and creates an initial commit containing only the listed files. An empty list creates an empty commit. |
| Session and repository | `octopus_workflow_summary` | Summarizes task counts, bounded task and worktree lists, verification failures, conflicts, and the repository integration queue. |
| Plans | `octopus_hash` | Generates a SHA-256 digest for plan/task `content_hash` values. |
| Plans | `octopus_plan_get`, `octopus_plan_upsert` | Reads or compare-and-swap updates a session-scoped plan. |
| Tasks | `octopus_task_create` | Creates a task with a JSON payload (maximum 64 KiB). |
| Tasks | `octopus_task_list`, `octopus_task_get` | Lists or reads tasks in the supplied session; `task_get` includes the JSON payload. |
| Tasks | `octopus_task_claim`, `octopus_task_start` | Claims a task directly, or claims/resumes it and provisions its worktree in one call. `task_start` is the normal worker path. |
| Tasks | `octopus_task_renew`, `octopus_task_transition` | Renews a task lease and completes or fails the leased task. |
| Tasks | `octopus_task_history`, `octopus_session_timeline` | Reads task lifecycle events or the session-scoped task timeline. |
| Worktrees | `octopus_worktree_create` | Creates or recovers the worktree for an already leased task; use `task_start` for normal startup. |
| Worktrees | `octopus_worktree_commit` | Commits only explicit paths in the active task worktree using GitPython. |
| Worktrees | `octopus_worktree_status`, `octopus_worktree_list` | Inspects registered worktrees without changing them. |
| Worktrees | `octopus_worktree_cleanup` | Removes a clean terminal worktree only after its claims are integrated or released; preserves the branch. |
| Edit coordination | `octopus_edit_conflicts` | Lists same-file edit claims and reports potential scope overlap and base-content equality. |
| Edit coordination | `octopus_edit_history` | Reads append-only claim and lease events for one task attempt. |
| Edit coordination | `octopus_edit_claim_release` | Releases an unused claim or audits a completed conflicted claim as superseded. |
| Edit coordination | `octopus_edit_lease_acquire`, `octopus_edit_lease_renew`, `octopus_edit_lease_release` | Manage exclusive per-file leases with TTLs and fencing tokens. |
| Integration | `octopus_worktree_conflict_check` | Compares claims and previews the actual Git merge with `git merge-tree`, without modifying the target branch. |
| Integration | `octopus_worktree_integration_queue` | Shows the repository-wide FIFO of ready, conflicted, or integrating claims. |
| Integration | `octopus_worktree_integrate` | Serializes and merges the oldest conflict-free task branch into the checked-out base branch. |
| Integration | `octopus_dolt_checkpoint` | Explicitly commits the shared Octopus control-plane state to Dolt. |
| Analytics | `octopus_analytics_ingest(session_id, plan_id)` | Explicitly snapshots persisted plan tasks into analytics; safe to repeat. |
| Analytics | `octopus_analytics_log`, `octopus_analytics_outcomes` | Reads recorded runs and outcomes. |
| Analytics | `octopus_analytics_asof`, `octopus_analytics_diff` | Reads supported analytics tables at a revision or compares revisions. |

The normal worker path is one `octopus_task_start` call; a separate
`octopus_worktree_create` is available only for recovery of an already leased
task. If `octopus_task_start` is unavailable to an agent, its MCP server is
misconfigured or stale; the agent must stop instead of using shell Git.

Plan/task calls require the supervisor's exact `session_id`. Pass it in the
initial `assign` message; task IDs alone do not identify a session.

### Edit claims, leases, and integration

Add intended edits to each code task's JSON payload. For example:

```json
{
  "edit_intents": [
    {
      "file_path": "app.py",
      "scope": "route:health",
      "intent_summary": "Add the GET /health route"
    }
  ]
}
```

`octopus_task_start` registers the claims against that task's base commit and
returns any overlapping claims. Claims do not prevent parallel work: agents can
edit the same file in separate Git worktrees. Claims include the base-file hash;
after `octopus_worktree_commit`, Octopus records the patch hash and marks the
claim `ready_to_merge`.

Use an exclusive file lease only for work that cannot safely proceed in
parallel. Leases are repository-wide, expire after 15–3600 seconds, and return
a random token plus a monotonically increasing fencing token. Renew and release
with both values. If a task payload lists paths in `exclusive_file_leases`, the
worker must hold a valid lease for each such path to commit it. For any active
lease, a matching token and fencing token are required to commit that file.
Release acquired leases before task success; terminal failed tasks have their
claims released and leases revoked.

For example, pass the returned credentials back to the commit tool as maps
keyed by the exact normalized path:

```text
octopus_worktree_commit(
  paths=["app.py"],
  lease_tokens={"app.py": "<lease_token>"},
  fencing_tokens={"app.py": 4},
  ...
)
```

After task success, `octopus_worktree_integrate` checks claims and the real
three-way Git merge, then serializes integration with a repository lock and
FIFO claim order. `octopus_worktree_conflict_check` is available as a separate
read-only preflight. Integration refuses dirty source checkouts, active file
leases, and actual Git conflicts. A conflicted
claim stays at the head of the queue; resolve or supersede it before allowing
later branches to integrate. After a resolver's replacement is integrated (or
the supervisor explicitly abandons the task branch), release each conflicted
claim with `octopus_edit_claim_release` and a reason. A branch with any released
claim is skipped by automatic integration; releasing a claim does not itself
merge or modify code.

Dolt stores the live coordination state and append-only events on its shared
branch; it does not create a Dolt commit for each SQL transaction or lease
heartbeat. After a plan or integration batch, call `octopus_dolt_checkpoint`
to create an explicit Dolt commit. This commit is **global to the currently
selected Dolt branch** and includes all pending changes there, not only the
supplied plan or CAO session. Per-agent Dolt branches are intentionally not
used for live locks, because isolated branch working sets would hide leases
from other workers.

### Creating plans and tasks

Omit `content_hash` in `octopus_plan_upsert` and `octopus_task_create` to let
the plugin calculate a canonical SHA-256 digest. Plan digests cover the plan ID,
run ID, steps, recovery policy, resolved inputs, and verification settings;
task digests cover the JSON payload. Explicit hashes remain accepted for
existing callers, and `octopus_hash` remains available. Pass `step_ids` as an array and
`recovery_policy` / `resolved_inputs` as JSON objects, not serialized JSON
strings.

Create a new plan with `expected_version=0`. To update a plan, first read it
with `octopus_plan_get` and pass the returned `version` as `expected_version`.
Only create or assign tasks after the plan upsert returns `ok: true`.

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

Plans, tasks, task leases, history, and lookups are scoped by the capability.
Reusing a plan or task name in another session creates a separate namespace.
Exclusive file leases are intentionally shared by all sessions using the same
local repository root so they can coordinate edits. Task creation validates
that its plan and every ancestor belong to the same session and plan. Keep the
capability private and share it only through the authorized delegation chain.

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

The plugin exposes status, analytics, plans, task lifecycle, worktree
coordination, and hash tools. Terminal and memory operations and external
mirror sync are unsupported. Analytics snapshots must be ingested explicitly
with `octopus_analytics_ingest`.
