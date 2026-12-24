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

## Make an existing profile use the tools

The plugin registers tools on both `cao-mcp-server` and `cao-ops-mcp-server`.
Agent profiles and their clients use the `cao-mcp-server` surface; clients
configured to use the ops surface can use the same tools through
`cao-ops-mcp-server`. Enabling one surface does not automatically enable the
other. Check the installed profile and available profiles with:

```sh
cao profile show <name>
cao profile list
```

For every available profile, ensure `cao-mcp-server` is configured and append
the Octopus guidance below to its existing instructions. Preserve all
current prompt and frontmatter content. Do not replace an existing profile.
For a built-in profile, first create a local profile copy containing the
complete built-in definition, then append the guidance to that copy; keep
role restrictions intact. Restart `cao-server` and reconnect MCP clients
after installation or profile changes.

Suggested instruction block to append:

```text
For each work request, call `octopus_status` and retain its `session_id`. Pass that value to every plan/task tool. When using CAO `assign`, include the same `session_id` and task id in the worker's initial instructions; the worker must pass that session id to its Octopus calls. Treat `session_id` as a bearer capability and only share it with workers authorized for that orchestrator. Read assigned task instructions with `octopus_task_get`; its JSON `payload` in Dolt is the durable execution source. Include complete worker instructions and expected results in the required object payload on `octopus_task_create`. Claim before work, renew while active, and transition with a useful summary. Child tasks must name a parent in the same plan and session. Do not create a separate task file as the source of truth. Preserve profile-specific restrictions: read-only profiles only inspect status/task payload and report to their caller. **Hard gate:** do not inspect or modify work artifacts, create files, or delegate until the plan and root task are confirmed stored and the root task is claimed. If a required Octopus call fails, stop immediately and report it; do not continue through another workflow. These instructions guide profiles but cannot technically enforce tool calls.
```

## Exposed tools

Each call validates the active CAO terminal from `CAO_TERMINAL_ID`, opens a
connection to Dolt, runs the requested operation, and closes the connection.
`octopus_status` returns the session capability needed by the plan/task tools.

- **Status:** `octopus_status` reports Octopus and Dolt health.
- **Analytics:** `octopus_analytics_log` reads the bounded log;
  `octopus_analytics_outcomes` reads recent outcomes.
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
scoped to the authenticated CAO session.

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
only. Terminal and memory operations are unsupported. Octopus sync is bounded
and partial: it reads at most one page per supported source and does not
advance durable cursors or perform deletions. Branch/merge and other
operations not listed above are unavailable through this plugin.

### Session ownership

The plugin validates the active terminal through CAO's API. `octopus_status`
returns the root session's `session_id`; every plan/task call requires that
value explicitly. It is a bearer capability: an orchestrator can pass it in a
CAO `assign` message to authorize that worker, including when the worker is
running under another CAO root. Independent sessions cannot access the data
using task or plan names alone. Missing or invalid capabilities are rejected.
A reused session name gets its own plan and task namespace. The authoritative key is the composite
`(session_id, plan_id)` for plans and `(session_id, task_id)` for tasks; names
alone never select data across sessions. Task creation also verifies that its
plan and every ancestor task belong to that same session and plan. Task audit
history and renewal idempotency keys are session-scoped as well.
Omit `parent_task_id` when creating the root task for a request. When
creating a child, pass its existing parent from the same plan and session.
Octopus validates the entire ancestor chain, records the parent, and derives
the root.
