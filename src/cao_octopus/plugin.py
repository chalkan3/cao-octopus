"""Octopus CAO plugin — Python-only implementation.

Connects directly to Dolt (MySQL protocol) via aiomysql, replacing the
previous Rust subprocess stdio bridge. Current-session identity is resolved
from ``CAO_TERMINAL_ID`` through the CAO terminal API; delegated tools use an
explicit session capability.
"""

import asyncio
import hashlib
import json
import logging
import math
import os
import re
import requests
from typing import Any, Awaitable, Callable, Optional

from cli_agent_orchestrator.plugins import CaoPlugin

from . import errors
from .db import db
from .repository import Repository
from .session import INCARNATION_RE, resolve_session_incarnation

_LOGGER = logging.getLogger(__name__)

# Session-scoped tools use either the current terminal or an explicit capability.
SESSION_SCOPED_TOOLS = {
    "octopus_status",
    "octopus_task_create",
    "octopus_task_claim",
    "octopus_task_renew",
    "octopus_task_transition",
    "octopus_task_history",
    "octopus_session_timeline",
    "octopus_plan_upsert",
    "octopus_plan_get",
    "octopus_task_list",
    "octopus_task_get",
    "octopus_analytics_log",
    "octopus_analytics_outcomes",
    "octopus_analytics_ingest",
    "octopus_analytics_asof",
    "octopus_analytics_diff",
}

EXPLICIT_SESSION_TOOLS = {
    "octopus_plan_get",
    "octopus_plan_upsert",
    "octopus_task_list",
    "octopus_task_get",
    "octopus_task_create",
    "octopus_task_claim",
    "octopus_task_renew",
    "octopus_task_transition",
    "octopus_task_history",
    "octopus_session_timeline",
    "octopus_analytics_ingest",
}

_TERMINAL_ID_RE = re.compile(r"^[0-9a-f]{8}$")

ToolHandler = Callable[[Repository, dict[str, Any]], Awaitable[dict[str, Any]]]
SimpleToolHandler = Callable[[], Awaitable[dict[str, Any]]]


class OctopusPlugin(CaoPlugin):
    """Expose Octopus tools directly on CAO MCP surfaces."""

    def on_mcp_server(self, mcp) -> None:
        @mcp.tool()
        async def octopus_status() -> dict[str, object]:
            """Return this CAO session's session_id capability for plan/task calls and delegation."""
            return await self._guarded("octopus_status", self._status, {})

        @mcp.tool()
        async def octopus_analytics_log(
            limit: int = 100, since: str | None = None
        ) -> dict[str, object]:
            """Read the bounded Octopus analytics log."""
            arguments: dict[str, Any] = {"limit": limit}
            if since is not None:
                arguments["since"] = since
            return await self._guarded(
                "octopus_analytics_log", self._analytics_log, arguments
            )

        @mcp.tool()
        async def octopus_analytics_outcomes(limit: int = 100) -> dict[str, object]:
            """Read recent Octopus analytics outcomes."""
            return await self._guarded(
                "octopus_analytics_outcomes", self._analytics_outcomes, {"limit": limit}
            )

        @mcp.tool()
        async def octopus_analytics_ingest(
            session_id: str, plan_id: str
        ) -> dict[str, object]:
            """Record an idempotent analytics snapshot from a session-scoped plan."""
            return await self._guarded(
                "octopus_analytics_ingest",
                self._analytics_ingest,
                {"session_id": session_id, "plan_id": plan_id},
            )

        @mcp.tool()
        async def octopus_analytics_asof(
            table: str, selector: dict[str, str], limit: int = 100
        ) -> dict[str, object]:
            """Read a mirror table at a branch or supported historical selector."""
            return await self._guarded(
                "octopus_analytics_asof",
                self._analytics_asof,
                {"table": table, "selector": selector, "limit": limit},
            )

        @mcp.tool()
        async def octopus_analytics_diff(
            table: str, from_ref: str, to_ref: str, limit: int = 100
        ) -> dict[str, object]:
            """Compare two Dolt revisions for one mirror table."""
            return await self._guarded(
                "octopus_analytics_diff",
                self._analytics_diff,
                {"table": table, "from_ref": from_ref, "to_ref": to_ref, "limit": limit},
            )

        @mcp.tool()
        async def octopus_plan_get(id: str, session_id: str) -> dict[str, object]:
            """Read a plan by id and the session capability shared by its orchestrator."""
            return await self._guarded(
                "octopus_plan_get",
                self._plan_get,
                {"id": id, "session_id": session_id},
            )

        @mcp.tool()
        async def octopus_plan_upsert(
            session_id: str,
            plan_id: str,
            run_id: str | None,
            expected_version: int,
            step_ids: Any,
            recovery_policy: Any,
            resolved_inputs: Any,
            content_hash: str,
        ) -> dict[str, object]:
            """Create or update a plan; returns session_id for delegated workers."""
            return await self._guarded(
                "octopus_plan_upsert",
                self._plan_upsert,
                {
                    "session_id": session_id,
                    "plan_id": plan_id,
                    "run_id": run_id,
                    "expected_version": expected_version,
                    "step_ids": step_ids,
                    "recovery_policy": recovery_policy,
                    "resolved_inputs": resolved_inputs,
                    "content_hash": content_hash,
                },
            )

        @mcp.tool()
        async def octopus_task_list(
            session_id: str, limit: int = 100
        ) -> dict[str, Any]:
            """List tasks using the session capability shared by their orchestrator."""
            return await self._guarded(
                "octopus_task_list",
                self._task_list,
                {"session_id": session_id, "limit": limit},
            )

        @mcp.tool()
        async def octopus_task_get(
            id: str, session_id: str
        ) -> dict[str, object]:
            """Read a task with its orchestrator-provided session capability."""
            return await self._guarded(
                "octopus_task_get",
                self._task_get,
                {"id": id, "session_id": session_id},
            )

        @mcp.tool()
        async def octopus_task_create(
            session_id: str,
            task_id: str,
            plan_id: str,
            content_hash: str,
            payload: dict[str, Any],
            parent_task_id: str | None = None,
        ) -> dict[str, object]:
            """Create a task; include its returned session_id with task_id in CAO assign."""
            return await self._guarded(
                "octopus_task_create",
                self._task_create,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "plan_id": plan_id,
                    "content_hash": content_hash,
                    "payload": payload,
                    "parent_task_id": parent_task_id,
                },
            )

        @mcp.tool()
        async def octopus_task_claim(
            session_id: str,
            task_id: str,
            owner: str,
            observed_status: str,
            observed_hash: str,
            new_hash: str,
        ) -> dict[str, object]:
            """Claim a task in the orchestrator session provided."""
            return await self._guarded(
                "octopus_task_claim",
                self._task_claim,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "observed_status": observed_status,
                    "observed_hash": observed_hash,
                    "new_hash": new_hash,
                },
            )

        @mcp.tool()
        async def octopus_task_renew(
            session_id: str,
            task_id: str,
            owner: str,
            content_hash: str,
            renewal_id: str,
        ) -> dict[str, object]:
            """Renew a lease in the provided session; reuse renewal_id for retries."""
            return await self._guarded(
                "octopus_task_renew",
                self._task_renew,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "content_hash": content_hash,
                    "renewal_id": renewal_id,
                },
            )

        @mcp.tool()
        async def octopus_task_transition(
            session_id: str,
            task_id: str,
            owner: str,
            observed_hash: str,
            content_hash: str,
            success: bool,
            error: str,
        ) -> dict[str, object]:
            """Complete or fail a leased task in the provided session."""
            return await self._guarded(
                "octopus_task_transition",
                self._task_transition,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "observed_hash": observed_hash,
                    "content_hash": content_hash,
                    "success": success,
                    "error": error,
                },
            )

        @mcp.tool()
        async def octopus_task_history(
            session_id: str, task_id: str, limit: int = 100
        ) -> dict[str, object]:
            """Read task history using the orchestrator-provided session capability."""
            return await self._guarded(
                "octopus_task_history",
                self._task_history,
                {"session_id": session_id, "task_id": task_id, "limit": limit},
            )

        @mcp.tool()
        async def octopus_session_timeline(
            session_id: str, limit: int = 100, status: str | None = None
        ) -> dict[str, object]:
            """Read a task timeline for the orchestrator session provided."""
            arguments: dict[str, object] = {"session_id": session_id, "limit": limit}
            if status is not None:
                arguments["status"] = status
            return await self._guarded(
                "octopus_session_timeline", self._session_timeline, arguments
            )

        @mcp.tool()
        async def octopus_hash(input: Any) -> dict[str, object]:
            """Generate a SHA-256 hash of a JSON value for use as content_hash in Octopus tools."""
            digest = hashlib.sha256(
                json.dumps(input, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            return errors.success({"content_hash": digest, "length": len(digest)})

    # ------------------------------------------------------------------ dispatch

    async def _guarded(
        self,
        tool_name: str,
        handler: ToolHandler | SimpleToolHandler,
        arguments: dict[str, Any],
    ) -> dict[str, Any]:
        """Resolve caller identity and use the supplied session capability."""
        try:
            timeout = float(os.environ.get("OCTOPUS_MCP_TIMEOUT_SECONDS", "15"))
        except (TypeError, ValueError):
            return errors.error(
                "not_configured", "timeout configuration is invalid"
            )
        if not math.isfinite(timeout) or not 0 < timeout <= 60:
            return errors.error(
                "not_configured", "timeout must be between 0 and 60 seconds"
            )

        if tool_name == "octopus_hash":
            try:
                return await asyncio.wait_for(handler(), timeout=timeout)
            except asyncio.TimeoutError:
                return errors.error("timeout", "Octopus request timed out")
            except Exception:
                _LOGGER.exception("Octopus tool %s failed", tool_name)
                return errors.error("backend_error", "Octopus operation failed")

        requested_session_id: Optional[str] = None
        if tool_name in EXPLICIT_SESSION_TOOLS:
            candidate = arguments.get("session_id")
            if not isinstance(candidate, str) or not INCARNATION_RE.fullmatch(candidate):
                return errors.error(
                    "invalid_input",
                    "session_id is required and must be the 32-character capability "
                    "returned by the orchestrator",
                )
            requested_session_id = candidate

        session_id = requested_session_id
        if session_id is None:
            terminal_id = os.environ.get("CAO_TERMINAL_ID", "")
            if not _TERMINAL_ID_RE.match(terminal_id):
                return errors.error(
                    "identity_unavailable", "CAO_TERMINAL_ID missing or invalid"
                )

            try:
                session_id = await asyncio.wait_for(
                    resolve_session_incarnation(terminal_id, timeout),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                return errors.error(
                    "timeout",
                    f"timed out resolving CAO session for terminal {terminal_id}",
                )
            except ValueError as exc:
                msg = str(exc)
                if msg == "terminal not found":
                    return errors.error(
                        "not_found", f"CAO terminal {terminal_id} not found"
                    )
                if msg == "terminal not active":
                    return errors.error(
                        "identity_unavailable",
                        f"CAO terminal {terminal_id} is not active",
                    )
                # Network errors (could not reach CAO API, timeout, etc.)
                return errors.error(
                    "identity_unavailable",
                    f"could not resolve CAO session for terminal {terminal_id}: {msg}",
                )

        try:
            await db.connect()
        except Exception as exc:
            return errors.error(
                "backend_error",
                f"could not connect to Dolt/MySQL database: {exc}",
            )

        repo = Repository(requested_session_id or session_id)

        try:
            result = await asyncio.wait_for(handler(repo, arguments), timeout=timeout)
        except asyncio.TimeoutError:
            return errors.error("timeout", "Octopus request timed out")
        except Exception as exc:
            _LOGGER.exception("Octopus tool %s failed", tool_name)
            return errors.error(
                "backend_error", f"Octopus operation failed: {exc}"
            )
        finally:
            await db.disconnect()
        return result

    # ------------------------------------------------------------------ handlers

    async def _status(self, repo: Repository, arguments: dict[str, Any]) -> dict[str, Any]:
        data = await repo.status()
        return errors.success(data)

    async def _analytics_log(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.analytics_log(
            int(arguments.get("limit", 100)),
            arguments.get("since"),
        )
        return errors.success(data)

    async def _analytics_outcomes(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.analytics_outcomes(int(arguments.get("limit", 100)))
        return errors.success(data)

    async def _analytics_ingest(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.analytics_ingest(arguments["plan_id"])
        status = data.get("status")
        if status == "not_found":
            return errors.error("not_found", "plan not found in this session")
        if status == "no_tasks":
            return errors.error("not_found", "plan has no tasks to ingest")
        if status == "invalid_input":
            return errors.error("invalid_input", "plan_id is invalid")
        return errors.success(data)

    async def _analytics_asof(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.analytics_asof(
            arguments["table"],
            arguments["selector"],
            int(arguments.get("limit", 100)),
        )
        if data.get("status") == "error":
            return errors.error(
                "invalid_input", data["error"]["code"]
            )
        return errors.success(data)

    async def _analytics_diff(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.analytics_diff(
            arguments["table"],
            arguments["from_ref"],
            arguments["to_ref"],
            int(arguments.get("limit", 100)),
        )
        if data.get("status") == "error":
            return errors.error(
                "invalid_input", data["error"]["code"]
            )
        return errors.success(data)

    async def _plan_get(self, repo: Repository, arguments: dict[str, Any]) -> dict[str, Any]:
        data = await repo.plan_get(arguments["id"])
        if data is None:
            return errors.error("not_found", "plan not found")
        return errors.success(data)

    async def _plan_upsert(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.plan_upsert(
            arguments["plan_id"],
            arguments.get("run_id"),
            int(arguments["expected_version"]),
            arguments["step_ids"],
            arguments["recovery_policy"],
            arguments["resolved_inputs"],
            arguments["content_hash"],
        )
        if data.get("status") == "conflict":
            return errors.error(
                "invalid_input",
                f"plan version conflict for {arguments['plan_id']}",
            )
        return errors.success(data)

    async def _task_list(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.task_list(int(arguments.get("limit", 100)))
        return errors.success(data)

    async def _task_get(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.task_get(arguments["id"])
        if data is None:
            return errors.error("not_found", "task not found")
        return errors.success(data)

    async def _task_create(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.task_create(
            arguments["task_id"],
            arguments["plan_id"],
            arguments["content_hash"],
            arguments["payload"],
            arguments.get("parent_task_id"),
        )
        if data.get("status") == "conflict":
            reason = data.get("reason")
            if reason == "parent_plan_mismatch":
                message = "parent task must belong to the same plan and session"
            elif reason == "invalid_parent_chain":
                message = "parent task hierarchy is invalid"
            elif reason == "task_exists":
                message = f"task {arguments['task_id']} already exists"
            else:
                message = "invalid task or plan reference"
            return errors.error("invalid_input", message)
        if data.get("status") == "invalid_reference":
            reference = data.get("reference")
            label = "plan" if reference == "plan" else "parent task"
            return errors.error(
                "not_found", f"{label} not found in the current plan session"
            )
        return errors.success(data)

    async def _task_claim(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        claimed = await repo.task_claim(
            arguments["task_id"],
            arguments["owner"],
            arguments["observed_status"],
            arguments["observed_hash"],
            arguments["new_hash"],
        )
        return errors.success(claimed)

    async def _task_renew(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        renewed = await repo.task_renew(
            arguments["task_id"],
            arguments["owner"],
            arguments["content_hash"],
            arguments["renewal_id"],
        )
        return errors.success(renewed)

    async def _task_transition(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.task_transition(
            arguments["task_id"],
            arguments["owner"],
            arguments["observed_hash"],
            arguments["content_hash"],
            arguments["success"],
            arguments["error"],
        )
        if data.get("status") == "conflict":
            return errors.error(
                "invalid_input", f"task {arguments['task_id']} transition conflict"
            )
        return errors.success(data)

    async def _task_history(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.task_history(
            arguments["task_id"], int(arguments.get("limit", 100))
        )
        return errors.success(data)

    async def _session_timeline(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        data = await repo.session_timeline(
            int(arguments.get("limit", 100)),
            arguments.get("status"),
        )
        return errors.success(data)
