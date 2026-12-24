# Install and configure the Octopus CAO plugin

This guide installs the Python implementation that registers Octopus tools
on CAO MCP surfaces. The plugin connects directly to Dolt (MySQL protocol)
via aiomysql and no longer requires a Rust subprocess bridge. Every profile
that handles work must have access to `cao-mcp-server` and must be extended
with the Octopus workflow guidance so workers read task instructions from
Dolt payloads.

## Prerequisites

- CAO **2.6.0**. The package pins `cli-agent-orchestrator==2.6.0`.
- A Python/uv environment running `cao-server`.
- A running Dolt/MySQL instance reachable via `OCTOPUS_DATABASE_URL`
  (defaults to `mysql://root@127.0.0.1:3306/octopus`).

Install `cao-octopus` into the same Python environment as `cao-server`;
installing it into a separate Python environment will not register its entry
point with the running server.

## Install from GitHub

Install the package into the same `uv` tool environment as `cao-server`. Replace
the repository URL with the public or private GitHub repository containing this
project:

```sh
uv tool install --reinstall cli-agent-orchestrator==2.6.0 \
  --with "cao-octopus @ git+https://github.com/chalkan3/cao-octopus.git"
```

For a local checkout, run the same command from the project root and replace
the `--with` argument with `--with-editable .`. During development, prepare the
project and run its tests with:

```sh
uv sync --group dev
uv run pytest
uv build
```

`uv.lock` pins the resolved dependency graph, while `pyproject.toml` declares
the package metadata, runtime dependencies, CAO entry point, and test tools.
The distributable package includes the SQL migrations it needs at runtime.

Restart `cao-server` after installation or plugin changes. Restart/reload the
CAO MCP client process or session too, so it reconnects and fetches the
registered tools.

## Database setup

On first database connection, the plugin applies its bundled migrations
(001 through 009) in order. Migration 006 adds `session_id` as
`VARBINARY(32)` to plans, tasks, and leases, making them session-scoped. Set
`OCTOPUS_MIGRATIONS_DIR` only when you need to use a separate migrations
directory instead of the packaged files.

| Variable | Default | Meaning |
| --- | --- | --- |
| `OCTOPUS_DATABASE_URL` | `mysql://root@127.0.0.1:3306/octopus` | Dolt/MySQL connection DSN. |
| `OCTOPUS_MCP_TIMEOUT_SECONDS` | `15` | Per-call timeout in seconds; must satisfy `0 < value <= 60`. |
| `OCTOPUS_MIGRATIONS_DIR` | Bundled with the package | Optional path to a directory containing the ordered SQL migrations. |

## Update the `code_supervisor` and `developer` profiles

The Octopus tools are registered on `cao-mcp-server` and
`cao-ops-mcp-server`. Agent profiles normally use `cao-mcp-server`; enabling
one server does not automatically enable the other. Both the supervisor that
creates and assigns work and the developer that executes it need the correct
instructions and MCP access.

### 1. Check the profile names and MCP access

The standard profile names are `code_supervisor` and `developer`. List and
inspect the profiles in your CAO installation; deployments may use different
names or customized copies:

```sh
cao profile list
cao profile show code_supervisor
cao profile show developer
```

Confirm that both profiles have `cao-mcp-server` enabled and that their
existing role/tool restrictions are correct. Do not give a read-only profile
write tools just to make Octopus work.

### 2. Export the complete profiles before editing

The examples below use the local CAO API at port `9889`; change the URL if your
server uses another host or port. `jq` is used to safely preserve Markdown and
YAML when extracting profile content.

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

`GET /agents/profiles/{name}/source` returns the complete profile Markdown,
including its YAML front matter. Keep that front matter and the existing
instructions; append the role-specific block below to the matching file.
`PUT /agents/profiles/{name}` replaces the whole profile, so never submit only
the added block. If your profile has a different name, use that name in the
API path and filename.

### 3. Add the supervisor instructions

Append this block to `code_supervisor.md` (or the profile used to create the
supervisor):

```text
## Octopus session handoff - supervisor

- Before creating or selecting a plan/task, call `octopus_status` and retain
  the exact `session_id` it returns.
- Pass that same `session_id` to every Octopus plan/task tool call. It is
  required by the current tool schema.
- When creating a task, store the full execution instructions and expected
  result in its JSON `payload`.
- In the initial CAO `assign`/handoff message, include both the exact
  `task_id` and `session_id`. Do not assign a worker with only a task ID.
- The worker must use the supplied `session_id` for task read, claim, renew,
  list, and transition calls. Do not claim a worker's task as the supervisor.
- After the plan's tasks have reached their final states, call
  `octopus_analytics_ingest` with that plan's `session_id` and `plan_id`.
  It snapshots persisted state, is safe to retry, and does not invent scores.
- If the capability is missing or an Octopus call fails, do not assign or
  continue through another workflow; stop and report the error.
- Treat `session_id` as a bearer capability. Share it only with the worker
  authorized for that task.
```

The `session_id` returned by `octopus_status` is the scope for the
orchestrator's plan and tasks. Include it in the worker's first message along
with the task ID so that the worker can access exactly that scope.

### 4. Add the developer instructions

Append this block to `developer.md` (or the profile used by assigned workers):

```text
## Octopus session handoff - developer

- An Octopus assignment must include both `task_id` and the supervisor's
  `session_id`.
- Before editing files or doing task work, call `octopus_task_get` with both
  values, read its `payload`, and claim the task in that same session.
- Pass the exact same `session_id` to every task list/get/claim/renew/transition
  call for the task.
- Do not call `octopus_status` and substitute the worker's own session for the
  supervisor-provided capability; that may select a different task namespace.
- If the assignment has no `session_id`, do not start the work or edit files.
  Ask the supervisor to resend the assignment with the capability.
- Do not invent or manually report analytics. Complete the task lifecycle
  transition; the supervisor ingests the plan's persisted task states after
  the workers finish.
- If an Octopus call fails, stop and report the error; do not continue using a
  separate task file or another workflow.
- Treat `session_id` as a bearer capability and do not share it outside the
  authorized worker chain.
```

For example, the read calls require the session explicitly:

```text
octopus_task_get(id="<task_id>", session_id="<session_id>")
octopus_task_list(session_id="<session_id>")
```

Other task lifecycle tools also require that same `session_id`, in addition to
their other required arguments. The JSON `payload` returned by
`octopus_task_get` is the durable source of execution instructions; do not
use a separate task file as the source of truth.

### 5. Validate, save, and verify both profiles

Validate the complete profile files before replacing the server copies. The
validation endpoint returns `valid: true` only when there are no validation
errors:

```bash
set -euo pipefail

for profile in code_supervisor developer; do
  jq -Rs '{content: .}' < "$profile.md" |
    curl -fsS -X POST "$CAO_API_URL/agents/profiles/validate" \
      -H 'Content-Type: application/json' --data-binary @- |
    jq -e '.valid == true' > /dev/null
done
```

After both validate, replace each complete profile:

```sh
for profile in code_supervisor developer; do
  jq -Rs '{content: .}' < "$profile.md" |
    curl -fsS -X PUT "$CAO_API_URL/agents/profiles/$profile" \
      -H 'Content-Type: application/json' --data-binary @-
done
```

Verify that the API serves the updated instructions and inspect the parsed
MCP configuration:

```sh
for profile in code_supervisor developer; do
  curl -fsS "$CAO_API_URL/agents/profiles/$profile" |
    jq '{name, mcpServers, has_session_rules:
      (.system_prompt | contains("session_id"))}'
done
```

Prompt-only profile updates apply to newly created agents; an already-running
supervisor or worker keeps its original prompt, so start a new agent/session
or reassign the task to a new worker. Changing `mcpServers` requires a new or
reloaded agent/MCP client. Restart `cao-server` as well when installing or
changing the plugin registration. A prompt is guidance, not technical
enforcement: verify that a test worker actually reads and claims its task
before doing work.

## Exposed tools

Each database call opens a connection to Dolt, runs the requested operation,
and closes the connection. `octopus_status` resolves the active CAO terminal
from `CAO_TERMINAL_ID` and returns the session capability needed by the
plan/task tools. Plan/task calls use the explicit capability, so an authorized
worker can continue using its assigned scope after the originating terminal
has finished.

- **Status:** `octopus_status` reports Octopus and Dolt health.
- **Analytics:** `octopus_analytics_log` reads the bounded log;
  `octopus_analytics_outcomes` reads recent outcomes.
  `octopus_analytics_ingest(session_id, plan_id)` explicitly snapshots the
  persisted tasks for one plan into the analytics tables. It is idempotent
  and can be repeated after task state changes; it records no score.
- **Plans:** `octopus_plan_get` reads a plan; `octopus_plan_upsert` creates
  or compare-and-swap updates one.
- **Tasks:** `octopus_task_list` and `octopus_task_get` read tasks;
  `octopus_task_get` returns the session-scoped JSON `payload` containing
  execution instructions. `octopus_task_create` requires a JSON object
  payload (maximum 64 KiB) and stores it with the task in Dolt.
  `octopus_task_claim` claims an eligible task; `octopus_task_renew` renews
  its lease using a unique `renewal_id` for each logical renewal (reuse the
  ID only for retries); `octopus_task_transition` completes or fails a
  leased task. `octopus_task_history` reads a task's lifecycle history.
  `octopus_session_timeline` reads all tasks in the current session.
- **Hash:** `octopus_hash` generates a SHA-256 digest of a JSON value for
  use as `content_hash` in Octopus tools.

Migration 007 adds `tasks.payload_json`. Existing tasks may have no payload;
new task creation requires an object no larger than 64 KiB. Task reads remain
scoped to the explicitly supplied session capability.
Analytics tables are separate from task records and stay empty until populated.
Call `octopus_analytics_ingest` with the plan's `session_id` and `plan_id` to
record a run, one step per persisted task, and outcomes for terminal tasks.
It derives success only from `succeeded`/`dead` task states, leaves score
unset, and can be safely retried. The analytics read tools expose aggregate
records globally; generated IDs are opaque and do not expose task IDs,
payloads, or the session capability.

## Verify the setup

1. Where feasible, check that the package entry point and import are visible
   to the Python environment used by CAO. For an activated venv, for example:

   ```sh
   python -c 'from importlib.metadata import entry_points; print([e for e in entry_points(group="cao.plugins") if e.name == "octopus"])'
   python -c 'import cao_octopus.plugin; print("plugin import ok")'
   ```

2. Restart `cao-server` and inspect its startup log for `Loaded CAO plugin: octopus`.
3. Reconnect the CAO MCP client/session and verify the tool names above appear.
4. Call `octopus_status`. A successful response has `ok: true` with a `data`
   object. `not_configured` usually means timeout configuration is invalid;
   `identity_unavailable` means the CAO terminal is missing or no longer
   active; `not_found` identifies a missing plan or task; `backend_error`
   is reserved for other tool failures; malformed responses use
   `invalid_response` or `protocol_error`.

These checks do not prove every Octopus MVP gate.

## Scope and limitations

The plugin exposes status, analytics, plans, task lifecycle, and hash tools
only. Terminal and memory operations are unsupported. External mirror sync is
not implemented here; `octopus_analytics_ingest` is the explicit task-to-
analytics snapshot operation. Branch/merge and other operations not listed
above are unavailable through this plugin.

### Session ownership

The plugin validates the active terminal through CAO's API when resolving the
current session, including for `octopus_status`. `octopus_status` returns the
root session's `session_id`; every plan/task call requires that value
explicitly. For these calls, the capability itself authorizes the scope and
does not depend on the originating terminal still being active. An
orchestrator can pass it in a CAO `assign` message to authorize that worker,
including when the worker is running under another CAO root or the
orchestrator terminal has finished. Independent sessions cannot access the
data using task or plan names alone. Missing or invalid capabilities are
rejected.
A reused session name gets its own plan and task namespace. The authoritative key is the composite
`(session_id, plan_id)` for plans and `(session_id, task_id)` for tasks; names
alone never select data across sessions. Task creation also verifies that its
plan and every ancestor task belong to that same session and plan. Task audit
history and renewal idempotency keys are session-scoped as well.
Omit `parent_task_id` when creating the root task for a request. When
creating a child, pass its existing parent from the same plan and session.
Octopus validates the entire ancestor chain, records the parent, and derives
the root.
