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
import tempfile
import secrets
import subprocess
import requests
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

from cli_agent_orchestrator.plugins import CaoPlugin
from git.exc import GitCommandError

from . import errors
from .db import db
from .repository import Repository
from .session import (
    INCARNATION_RE,
    resolve_session_incarnation,
    resolve_terminal_working_directory,
)
from .worktrees import (
    WorktreeError,
    commit_worktree_paths,
    create_initial_commit,
    create_task_worktree,
    create_scratch_worktree,
    ensure_repository,
    inspect_repository,
    inspect_worktree,
    integration_blockers,
    classify_integration_queue,
    check_merge_conflicts,
    file_blob_hash,
    integrate_worktree_branch,
    normalize_repo_path,
    patch_hash,
    remove_clean_worktree,
    remove_scratch_worktree,
    worktree_identity,
)

_LOGGER = logging.getLogger(__name__)


def _content_digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()

# Session-scoped tools use either the current terminal or an explicit capability.
SESSION_SCOPED_TOOLS = {
    "octopus_status",
    "octopus_workspace_start",
    "octopus_workflow_summary",
    "octopus_task_create",
    "octopus_task_start",
    "octopus_repository_prepare",
    "octopus_worktree_create",
    "octopus_worktree_commit",
    "octopus_worktree_status",
    "octopus_worktree_list",
    "octopus_worktree_cleanup",
    "octopus_edit_conflicts",
    "octopus_edit_history",
    "octopus_edit_claim_release",
    "octopus_edit_lease_acquire",
    "octopus_edit_lease_renew",
    "octopus_edit_lease_release",
    "octopus_worktree_conflict_check",
    "octopus_worktree_integration_queue",
    "octopus_worktree_integrate",
    "octopus_dolt_checkpoint",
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
    "octopus_workflow_summary",
    "octopus_plan_get",
    "octopus_plan_upsert",
    "octopus_task_list",
    "octopus_task_get",
    "octopus_task_create",
    "octopus_task_start",
    "octopus_repository_prepare",
    "octopus_worktree_create",
    "octopus_worktree_commit",
    "octopus_worktree_status",
    "octopus_worktree_list",
    "octopus_worktree_cleanup",
    "octopus_edit_conflicts",
    "octopus_edit_history",
    "octopus_edit_claim_release",
    "octopus_edit_lease_acquire",
    "octopus_edit_lease_renew",
    "octopus_edit_lease_release",
    "octopus_worktree_conflict_check",
    "octopus_worktree_integration_queue",
    "octopus_worktree_integrate",
    "octopus_dolt_checkpoint",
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
        async def octopus_workspace_start(
            prepare: bool = True,
            paths: list[str] | None = None,
            message: str = "Initialize repository",
        ) -> dict[str, object]:
            """Inspect the CAO terminal directory and optionally create its initial Git commit."""
            return await self._guarded(
                "octopus_workspace_start",
                self._workspace_start,
                {"prepare": prepare, "paths": paths, "message": message},
            )

        @mcp.tool()
        async def octopus_workflow_summary(
            session_id: str, plan_id: str | None = None, limit: int = 100
        ) -> dict[str, object]:
            """Summarize tasks, worktrees, integration queue, and verification failures."""
            return await self._guarded(
                "octopus_workflow_summary",
                self._workflow_summary,
                {"session_id": session_id, "plan_id": plan_id, "limit": limit},
            )

        @mcp.tool()
        async def octopus_repository_prepare(
            session_id: str, paths: list[str], message: str
        ) -> dict[str, object]:
            """Create the initial Git commit from listed files; an empty list creates an empty commit."""
            return await self._guarded(
                "octopus_repository_prepare",
                self._repository_prepare,
                {"session_id": session_id, "paths": paths, "message": message},
            )

        @mcp.tool()
        async def octopus_task_start(
            session_id: str, task_id: str, owner: str
        ) -> dict[str, object]:
            """Claim or resume a task and return its isolated Git worktree in one call."""
            return await self._guarded(
                "octopus_task_start",
                self._task_start,
                {"session_id": session_id, "task_id": task_id, "owner": owner},
            )

        @mcp.tool()
        async def octopus_worktree_create(
            session_id: str, task_id: str, owner: str
        ) -> dict[str, object]:
            """Recover or prepare the worktree for an already leased task."""
            return await self._guarded(
                "octopus_worktree_create",
                self._worktree_create,
                {"session_id": session_id, "task_id": task_id, "owner": owner},
            )

        @mcp.tool()
        async def octopus_worktree_commit(
            session_id: str,
            task_id: str,
            owner: str,
            paths: list[str],
            message: str,
            lease_tokens: dict[str, str] | None = None,
            fencing_tokens: dict[str, int] | None = None,
        ) -> dict[str, object]:
            """Commit only the explicit changed paths in the active task worktree using GitPython."""
            return await self._guarded(
                "octopus_worktree_commit",
                self._worktree_commit,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "paths": paths,
                    "message": message,
                    "lease_tokens": lease_tokens or {},
                    "fencing_tokens": fencing_tokens or {},
                },
            )

        @mcp.tool()
        async def octopus_edit_conflicts(
            session_id: str, task_id: str, attempt: int | None = None
        ) -> dict[str, object]:
            """Compare this task's file claims with active claims in the same repository."""
            return await self._guarded(
                "octopus_edit_conflicts",
                self._edit_conflicts,
                {"session_id": session_id, "task_id": task_id, "attempt": attempt},
            )

        @mcp.tool()
        async def octopus_edit_history(
            session_id: str,
            task_id: str,
            attempt: int,
            limit: int = 100,
        ) -> dict[str, object]:
            """Read append-only claim and file-lease events for one task attempt."""
            return await self._guarded(
                "octopus_edit_history",
                self._edit_history,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "attempt": attempt,
                    "limit": limit,
                },
            )

        @mcp.tool()
        async def octopus_edit_claim_release(
            session_id: str,
            task_id: str,
            owner: str,
            file_path: str,
            reason: str = "",
        ) -> dict[str, object]:
            """Release an unused claim or audit a superseded conflicted claim."""
            return await self._guarded(
                "octopus_edit_claim_release",
                self._edit_claim_release,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "file_path": file_path,
                    "reason": reason,
                },
            )

        @mcp.tool()
        async def octopus_edit_lease_acquire(
            session_id: str,
            task_id: str,
            owner: str,
            file_path: str,
            ttl_seconds: int = 120,
            intent_summary: str = "",
        ) -> dict[str, object]:
            """Acquire an exclusive file lease with TTL and a fencing token."""
            return await self._guarded(
                "octopus_edit_lease_acquire",
                self._edit_lease_acquire,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "file_path": file_path,
                    "ttl_seconds": ttl_seconds,
                    "intent_summary": intent_summary,
                },
            )

        @mcp.tool()
        async def octopus_edit_lease_renew(
            session_id: str,
            task_id: str,
            owner: str,
            file_path: str,
            lease_token: str,
            fencing_token: int,
            ttl_seconds: int = 120,
        ) -> dict[str, object]:
            """Renew only the active lease identified by its token and fencing number."""
            return await self._guarded(
                "octopus_edit_lease_renew",
                self._edit_lease_renew,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "file_path": file_path,
                    "lease_token": lease_token,
                    "fencing_token": fencing_token,
                    "ttl_seconds": ttl_seconds,
                },
            )

        @mcp.tool()
        async def octopus_edit_lease_release(
            session_id: str,
            task_id: str,
            owner: str,
            file_path: str,
            lease_token: str,
            fencing_token: int,
        ) -> dict[str, object]:
            """Release only the active lease identified by its token and fencing number."""
            return await self._guarded(
                "octopus_edit_lease_release",
                self._edit_lease_release,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "file_path": file_path,
                    "lease_token": lease_token,
                    "fencing_token": fencing_token,
                },
            )

        @mcp.tool()
        async def octopus_worktree_conflict_check(
            session_id: str,
            task_id: str,
            attempt: int | None = None,
            target_branch: str | None = None,
        ) -> dict[str, object]:
            """Check Dolt claim overlaps and preview Git merge conflicts without merging."""
            return await self._guarded(
                "octopus_worktree_conflict_check",
                self._worktree_conflict_check,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "attempt": attempt,
                    "target_branch": target_branch,
                },
            )

        @mcp.tool()
        async def octopus_worktree_integration_queue(
            session_id: str,
            task_id: str,
            attempt: int | None = None,
            limit: int = 100,
        ) -> dict[str, object]:
            """List the repository-wide FIFO of committed edit claims awaiting integration."""
            return await self._guarded(
                "octopus_worktree_integration_queue",
                self._worktree_integration_queue,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "attempt": attempt,
                    "limit": limit,
                },
            )

        @mcp.tool()
        async def octopus_worktree_integrate(
            session_id: str,
            task_id: str,
            owner: str,
            target_branch: str | None = None,
        ) -> dict[str, object]:
            """Safely merge the oldest conflict-free task branch into the checked-out base branch."""
            return await self._guarded(
                "octopus_worktree_integrate",
                self._worktree_integrate,
                {
                    "session_id": session_id,
                    "task_id": task_id,
                    "owner": owner,
                    "target_branch": target_branch,
                },
            )

        @mcp.tool()
        async def octopus_dolt_checkpoint(
            session_id: str, plan_id: str, message: str
        ) -> dict[str, object]:
            """Create an explicit Dolt commit for the shared Octopus control-plane state."""
            return await self._guarded(
                "octopus_dolt_checkpoint",
                self._dolt_checkpoint,
                {
                    "session_id": session_id,
                    "plan_id": plan_id,
                    "message": message,
                },
            )

        @mcp.tool()
        async def octopus_worktree_status(
            session_id: str, task_id: str, attempt: int | None = None
        ) -> dict[str, object]:
            """Inspect a registered task worktree without changing it."""
            return await self._guarded(
                "octopus_worktree_status",
                self._worktree_status,
                {"session_id": session_id, "task_id": task_id, "attempt": attempt},
            )

        @mcp.tool()
        async def octopus_worktree_list(
            session_id: str, task_id: str | None = None, limit: int = 100
        ) -> dict[str, object]:
            """List the registered worktrees in the supplied Octopus session."""
            return await self._guarded(
                "octopus_worktree_list",
                self._worktree_list,
                {"session_id": session_id, "task_id": task_id, "limit": limit},
            )

        @mcp.tool()
        async def octopus_worktree_cleanup(
            session_id: str, task_id: str, attempt: int | None = None
        ) -> dict[str, object]:
            """Remove only a clean worktree whose task is already terminal; retain its branch."""
            return await self._guarded(
                "octopus_worktree_cleanup",
                self._worktree_cleanup,
                {"session_id": session_id, "task_id": task_id, "attempt": attempt},
            )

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
            step_ids: list[str],
            recovery_policy: dict[str, Any],
            resolved_inputs: dict[str, Any],
            content_hash: str | None = None,
            verify_cmd: str | None = None,
            verify_timeout_seconds: int | None = None,
        ) -> dict[str, object]:
            """Create/update a plan; calculate its content hash when omitted."""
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
                    "verify_cmd": verify_cmd,
                    "verify_timeout_seconds": verify_timeout_seconds,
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
            payload: dict[str, Any],
            content_hash: str | None = None,
            parent_task_id: str | None = None,
        ) -> dict[str, object]:
            """Create a task; hash its JSON payload when content_hash is omitted."""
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
            digest = _content_digest(input)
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

    async def _workspace_start(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        working_directory, failure = await self._terminal_working_directory(repo)
        if failure:
            return failure
        paths = arguments.get("paths")
        if paths is None:
            paths = []
        if not isinstance(paths, list):
            return errors.error("invalid_input", "paths must be a list of relative file paths")
        if not isinstance(arguments.get("prepare"), bool):
            return errors.error("invalid_input", "prepare must be a boolean")
        try:
            if arguments["prepare"]:
                result = await asyncio.to_thread(
                    create_initial_commit,
                    working_directory,
                    paths,
                    arguments["message"],
                    "Octopus Supervisor",
                    "octopus@localhost",
                )
            else:
                if paths:
                    return errors.error("invalid_input", "paths require prepare=true")
                result = None
            repository = await asyncio.to_thread(
                ensure_repository if arguments["prepare"] else inspect_repository,
                working_directory,
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        return errors.success({
            "session_id": repo.session,
            "working_directory": working_directory,
            "repository_root": str(repository.root) if repository else working_directory,
            "head_commit": repository.head_commit if repository else None,
            "branch": repository.branch_name if repository else None,
            "prepared": result,
            "next_action": "create_plan" if repository and repository.head_commit else "prepare_repository",
        })

    @staticmethod
    def _missing_initial_commit(repository: Any) -> dict[str, Any]:
        result = errors.error(
            "invalid_input",
            f"repository at {repository.root} has no initial commit; call "
            "octopus_repository_prepare with paths: [] or octopus_workspace_start",
        )
        result["error"]["repository_root"] = str(repository.root)
        result["error"]["next_action"] = "prepare_repository"
        return result

    async def _terminal_working_directory(
        self, repo: Repository
    ) -> tuple[str | None, dict[str, Any] | None]:
        terminal_id = os.environ.get("CAO_TERMINAL_ID", "")
        if not _TERMINAL_ID_RE.fullmatch(terminal_id):
            return None, errors.error(
                "identity_unavailable", "CAO_TERMINAL_ID missing or invalid"
            )
        timeout = float(os.environ.get("OCTOPUS_MCP_TIMEOUT_SECONDS", "15"))
        try:
            terminal_session = await resolve_session_incarnation(terminal_id, timeout)
            if terminal_session != repo.session:
                return None, errors.error(
                    "invalid_input",
                    "session_id does not match the current CAO terminal session",
                )
            working_directory = await resolve_terminal_working_directory(
                terminal_id, timeout
            )
        except ValueError as exc:
            return None, errors.error("identity_unavailable", str(exc))
        return working_directory, None

    async def _repository_prepare(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        working_directory, failure = await self._terminal_working_directory(repo)
        if failure:
            return failure
        try:
            result = await asyncio.to_thread(
                create_initial_commit,
                working_directory,
                arguments["paths"],
                arguments["message"],
                "Octopus Supervisor",
                "octopus@localhost",
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        return errors.success(result)

    async def _task_start(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task_id = arguments["task_id"]
        owner = arguments["owner"]
        if not isinstance(owner, str) or not owner or len(owner) > 128:
            return errors.error("invalid_input", "owner must be 1-128 characters")

        working_directory, failure = await self._terminal_working_directory(repo)
        if failure:
            return failure
        try:
            repository = await asyncio.to_thread(
                ensure_repository, working_directory
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))

        if repository.head_commit is None:
            return self._missing_initial_commit(repository)

        task = await repo.task_get(task_id)
        if task is None:
            return errors.error("not_found", f"task {task_id} not found in this session")
        try:
            edit_intents = self._parse_edit_intents(task.get("payload"))
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        lease_active = self._lease_is_active(task.get("lease_until"))
        if task["status"] == "leased" and task["owner"] == owner and lease_active:
            claimed = True
        else:
            claimed = await repo.task_claim(
                task_id,
                owner,
                task["status"],
                task["content_hash"],
                task["content_hash"],
            )
        if not claimed:
            return errors.error(
                "invalid_input",
                f"task {task_id} is not claimable by owner {owner}; inspect its task state",
            )

        task = await repo.task_get(task_id)
        if task is None or task["status"] != "leased" or task["owner"] != owner:
            return errors.error(
                "backend_error", "task lease changed while preparing its worktree"
            )
        worktree = await self._prepare_task_worktree(repo, task, owner, repository)
        if not worktree["ok"]:
            return worktree
        claims_result = {"status": "ok", "claims": []}
        overlaps = []
        if edit_intents:
            claims_result = await self._register_edit_intents(
                repo,
                task,
                owner,
                worktree["data"],
                repository.repository_id,
                edit_intents,
            )
            if claims_result.get("status") != "ok":
                return errors.error(
                    "conflict",
                    f"could not register edit intents: {claims_result.get('reason', 'claim conflict')}",
                )
            overlaps = await repo.edit_claim_conflicts(
                task_id, int(task["attempts"]), repository.repository_id
            )
        return errors.success(
            {
                "session_id": repo.session,
                "task": {
                    "task_id": task["task_id"],
                    "plan_id": task["plan_id"],
                    "status": task["status"],
                    "owner": task["owner"],
                    "attempts": task["attempts"],
                    "content_hash": task["content_hash"],
                    "payload": task["payload"],
                },
                "lease_until": self._datetime_string(task.get("lease_until")),
                "worktree": worktree["data"],
                "edit_claims": claims_result["claims"],
                "edit_overlaps": overlaps,
            }
        )

    @staticmethod
    def _parse_edit_intents(payload: Any) -> list[dict[str, str]]:
        if not isinstance(payload, dict):
            return []
        raw_intents = payload.get("edit_intents", [])
        if raw_intents is None:
            return []
        if not isinstance(raw_intents, list) or len(raw_intents) > 128:
            raise WorktreeError("payload.edit_intents must be a list of at most 128 items")
        intents = []
        seen = set()
        for raw in raw_intents:
            if not isinstance(raw, dict):
                raise WorktreeError("each edit intent must be an object")
            file_path = normalize_repo_path(raw.get("file_path"))
            scope = raw.get("scope", "*")
            summary = raw.get("intent_summary", raw.get("intent", "Declared edit intent"))
            if not isinstance(scope, str) or not scope.strip() or len(scope) > 255:
                raise WorktreeError("edit intent scope must be 1-255 characters")
            if not isinstance(summary, str) or not summary.strip() or len(summary) > 1024:
                raise WorktreeError("edit intent summary must be 1-1024 characters")
            identity = (file_path, scope.strip())
            if identity in seen:
                raise WorktreeError("payload.edit_intents must not contain duplicate file/scope pairs")
            seen.add(identity)
            intents.append(
                {
                    "file_path": file_path,
                    "scope": scope.strip(),
                    "intent_summary": summary.strip(),
                }
            )
        return intents

    async def _make_edit_claim(
        self,
        repo: Repository,
        task: dict[str, Any],
        owner: str,
        worktree: dict[str, Any],
        repository_id: str,
        file_path: str,
        scope: str,
        intent_summary: str,
    ) -> dict[str, Any]:
        normalized_path = normalize_repo_path(file_path)
        file_path_hash = hashlib.sha256(normalized_path.encode("utf-8")).hexdigest()
        scope_hash = hashlib.sha256(scope.encode("utf-8")).hexdigest()
        attempt = int(task["attempts"])
        base_commit = worktree["base_commit"]
        base_blob_sha = await asyncio.to_thread(
            file_blob_hash,
            worktree["repository_root"],
            base_commit,
            normalized_path,
        )
        claim_id = hashlib.sha256(
            json.dumps(
                [
                    repo.session,
                    repository_id,
                    task["task_id"],
                    attempt,
                    file_path_hash,
                    scope_hash,
                ],
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
        return {
            "claim_id": claim_id,
            "repository_id": repository_id,
            "task_id": task["task_id"],
            "attempt": attempt,
            "file_path": normalized_path,
            "file_path_hash": file_path_hash,
            "scope": scope,
            "scope_hash": scope_hash,
            "owner": owner,
            "worktree_path": worktree["worktree_path"],
            "branch_name": worktree["branch"],
            "base_commit": base_commit,
            "base_blob_sha": base_blob_sha,
            "intent_summary": intent_summary,
        }

    async def _register_edit_intents(
        self,
        repo: Repository,
        task: dict[str, Any],
        owner: str,
        worktree: dict[str, Any],
        repository_id: str,
        intents: list[dict[str, str]],
    ) -> dict[str, Any]:
        claims = [
            await self._make_edit_claim(
                repo,
                task,
                owner,
                worktree,
                repository_id,
                intent["file_path"],
                intent["scope"],
                intent["intent_summary"],
            )
            for intent in intents
        ]
        return await repo.edit_claim_register_many(claims)

    async def _worktree_create(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        if (
            task["status"] != "leased"
            or task["owner"] != arguments["owner"]
            or not self._lease_is_active(task.get("lease_until"))
        ):
            return errors.error(
                "invalid_input", "worktree creation requires the active task lease owner"
            )
        working_directory, failure = await self._terminal_working_directory(repo)
        if failure:
            return failure
        try:
            repository = await asyncio.to_thread(
                ensure_repository, working_directory
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        if repository.head_commit is None:
            return self._missing_initial_commit(repository)
        try:
            edit_intents = self._parse_edit_intents(task.get("payload"))
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        worktree = await self._prepare_task_worktree(
            repo, task, arguments["owner"], repository
        )
        if not worktree["ok"]:
            return worktree
        worktree["data"]["edit_claims"] = []
        worktree["data"]["edit_overlaps"] = []
        if edit_intents:
            claims_result = await self._register_edit_intents(
                repo,
                task,
                arguments["owner"],
                worktree["data"],
                repository.repository_id,
                edit_intents,
            )
            if claims_result.get("status") != "ok":
                return errors.error("conflict", "could not register task edit intents")
            worktree["data"]["edit_claims"] = claims_result["claims"]
            worktree["data"]["edit_overlaps"] = await repo.edit_claim_conflicts(
                task["task_id"], int(task["attempts"]), repository.repository_id
            )
        return worktree

    async def _prepare_task_worktree(
        self,
        repo: Repository,
        task: dict[str, Any],
        owner: str,
        repository: Any,
    ) -> dict[str, Any]:
        attempt = int(task["attempts"])
        existing = await repo.worktree_get(task["task_id"], attempt)
        generated_path, generated_branch, key = worktree_identity(
            repository, repo.session, task["task_id"], attempt
        )
        if existing:
            if (
                existing["repository_id"] != repository.repository_id
                or existing["repository_root"] != str(repository.root)
            ):
                return errors.error(
                    "invalid_input",
                    "task attempt is already bound to a different repository",
                )
            worktree_path = existing["worktree_path"]
            branch = existing["branch"]
            base_commit = existing["base_commit"]
            path_hash = existing["path_hash"]
        else:
            worktree_path = str(generated_path)
            branch = generated_branch
            base_commit = repository.head_commit
            path_hash = hashlib.sha256(
                os.fsencode(str(generated_path))
            ).hexdigest()

        reservation = await repo.worktree_reserve(
            task["task_id"],
            attempt,
            repository.repository_id,
            str(repository.root),
            worktree_path,
            path_hash,
            branch,
            base_commit,
            owner,
        )
        if reservation["status"] != "ok":
            return errors.error(
                "invalid_input", "task worktree registry conflicts with this attempt"
            )

        try:
            result = await asyncio.to_thread(
                create_task_worktree,
                repository.root,
                worktree_path,
                branch,
                base_commit,
            )
            if not await repo.worktree_mark_ready(
                task["task_id"], attempt, result.head_commit
            ):
                return errors.error(
                    "backend_error", "worktree was created but its registry was not updated"
                )
        except (GitCommandError, OSError, WorktreeError) as exc:
            await repo.worktree_mark_error(task["task_id"], attempt, str(exc))
            if isinstance(exc, WorktreeError):
                return errors.error("invalid_input", str(exc))
            return errors.error("backend_error", f"could not prepare task worktree: {exc}")

        return errors.success(
            {
                "task_id": task["task_id"],
                "attempt": attempt,
                "repository_root": str(repository.root),
                "worktree_path": str(result.path),
                "branch": result.branch,
                "base_commit": base_commit,
                "head_commit": result.head_commit,
                "clean": result.clean,
                "status": "ready",
                "identity": key,
            }
        )

    async def _worktree_status(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        record = await self._select_worktree(
            repo, arguments["task_id"], arguments.get("attempt")
        )
        if record is None:
            return errors.error("not_found", "worktree not found in this session")
        result = dict(record)
        if record["state"] == "ready":
            try:
                actual = await asyncio.to_thread(
                    inspect_worktree, record["worktree_path"]
                )
                result.update(
                    {
                        "head_commit": actual.head_commit,
                        "branch": actual.branch,
                        "clean": actual.clean,
                        "git_status": actual.status,
                    }
                )
            except WorktreeError as exc:
                result["filesystem_error"] = str(exc)
        return errors.success(result)

    async def _worktree_list(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        records = await repo.worktree_list(
            arguments.get("task_id"), int(arguments.get("limit", 100))
        )
        return errors.success({"worktrees": records})

    async def _worktree_commit(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        if (
            task["status"] != "leased"
            or task["owner"] != arguments["owner"]
            or not self._lease_is_active(task.get("lease_until"))
        ):
            return errors.error(
                "invalid_input", "commits require the active task lease owner"
            )
        record = await repo.worktree_get(arguments["task_id"], task["attempts"])
        if record is None or record["state"] != "ready":
            return errors.error("not_found", "active task worktree is not registered")
        try:
            paths = [normalize_repo_path(path) for path in arguments["paths"]]
            if len(paths) > 128:
                return errors.error("invalid_input", "a single commit may include at most 128 paths")
            if len(set(paths)) != len(paths):
                return errors.error("invalid_input", "file paths must be unique")
            path_claims = [
                {
                    "file_path": path,
                    "file_path_hash": hashlib.sha256(path.encode("utf-8")).hexdigest(),
                }
                for path in paths
            ]
            payload = task.get("payload")
            required_raw = (
                payload.get("exclusive_file_leases", [])
                if isinstance(payload, dict)
                else []
            )
            if not isinstance(required_raw, list):
                return errors.error(
                    "invalid_input", "payload.exclusive_file_leases must be a list"
                )
            required_leases = {normalize_repo_path(path) for path in required_raw}
        except (TypeError, WorktreeError) as exc:
            return errors.error("invalid_input", str(exc))
        guard = await repo.edit_commit_guard(
            record["repository_id"],
            task["task_id"],
            int(task["attempts"]),
            arguments["owner"],
            path_claims,
            arguments.get("lease_tokens", {}),
            arguments.get("fencing_tokens", {}),
            required_leases,
        )
        if guard["status"] != "ok":
            return errors.error(
                "conflict",
                f"cannot commit {guard.get('file_path')}: {guard.get('reason')}",
            )

        existing_claims = await repo.edit_claims_for_task(
            task["task_id"], int(task["attempts"])
        )
        claims_to_register = []
        for path in paths:
            path_claims = [
                claim for claim in existing_claims if claim["file_path"] == path
            ]
            released_claims = [
                claim for claim in path_claims if claim["state"] == "released"
            ]
            if path_claims and not released_claims:
                continue
            intents = (
                [
                    {
                        "scope": claim["scope"],
                        "intent_summary": claim["intent_summary"],
                    }
                    for claim in released_claims
                ]
                if released_claims
                else [{"scope": "*", "intent_summary": "Committed file change"}]
            )
            for intent in intents:
                claims_to_register.append(
                    await self._make_edit_claim(
                        repo,
                        task,
                        arguments["owner"],
                        record,
                        record["repository_id"],
                        path,
                        intent["scope"],
                        intent["intent_summary"],
                    )
                )
        if claims_to_register:
            claim_result = await repo.edit_claim_register_many(claims_to_register)
            if claim_result.get("status") != "ok":
                return errors.error("conflict", "could not register committed file claims")

        author_email = (
            hashlib.sha256(arguments["owner"].encode("utf-8")).hexdigest()[:16]
            + "@octopus.local"
        )
        try:
            result = await asyncio.to_thread(
                commit_worktree_paths,
                record["worktree_path"],
                paths,
                arguments["message"],
                arguments["owner"],
                author_email,
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        if not await repo.worktree_update_head(
            arguments["task_id"], task["attempts"], result.head_commit
        ):
            return errors.error(
                "backend_error", "commit succeeded but worktree registry could not be updated"
            )
        committed_claims = []
        for path in paths:
            digest = await asyncio.to_thread(
                patch_hash,
                record["repository_root"],
                record["base_commit"],
                result.head_commit,
                path,
            )
            marked = await repo.edit_claim_mark_ready(
                task["task_id"],
                int(task["attempts"]),
                arguments["owner"],
                record["repository_id"],
                path,
                hashlib.sha256(path.encode("utf-8")).hexdigest(),
                digest,
            )
            if not marked:
                return errors.error(
                    "backend_error",
                    f"commit succeeded but edit claim for {path} could not be updated",
                )
            committed_claims.append({"file_path": path, "patch_sha": digest})
        overlaps = await repo.edit_claim_conflicts(
            task["task_id"], int(task["attempts"]), record["repository_id"]
        )
        return errors.success(
            {
                "task_id": arguments["task_id"],
                "attempt": task["attempts"],
                "branch": result.branch,
                "worktree_path": str(result.path),
                "head_commit": result.head_commit,
                "clean": result.clean,
                "edit_claims": committed_claims,
                "edit_overlaps": overlaps,
            }
        )

    async def _file_lease_claim(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return None, errors.error("not_found", "task not found in this session")
        owner = arguments["owner"]
        if (
            task["status"] != "leased"
            or task["owner"] != owner
            or not self._lease_is_active(task.get("lease_until"))
        ):
            return None, errors.error(
                "invalid_input", "file leases require the active task lease owner"
            )
        record = await repo.worktree_get(task["task_id"], int(task["attempts"]))
        if record is None or record["state"] != "ready":
            return None, errors.error("not_found", "active task worktree is not registered")
        try:
            file_path = normalize_repo_path(arguments["file_path"])
        except WorktreeError as exc:
            return None, errors.error("invalid_input", str(exc))

        claims = await repo.edit_claims_for_task(task["task_id"], int(task["attempts"]))
        existing = next(
            (claim for claim in claims if claim["file_path"] == file_path), None
        )
        if existing:
            claim = {
                **existing,
                "branch_name": existing["branch"],
                "intent_summary": existing["intent_summary"],
            }
        else:
            summary = arguments.get("intent_summary") or "Exclusive file edit"
            if not isinstance(summary, str) or not summary.strip() or len(summary) > 1024:
                return None, errors.error(
                    "invalid_input", "intent_summary must be 1-1024 characters"
                )
            claim = await self._make_edit_claim(
                repo,
                task,
                owner,
                record,
                record["repository_id"],
                file_path,
                "*",
                summary.strip(),
            )
            registered = await repo.edit_claim_register_many([claim])
            if registered.get("status") != "ok":
                return None, errors.error("conflict", "could not register file lease claim")
        claim["file_path"] = file_path
        claim["file_path_hash"] = hashlib.sha256(file_path.encode("utf-8")).hexdigest()
        claim["repository_id"] = record["repository_id"]
        claim["task_id"] = task["task_id"]
        claim["attempt"] = int(task["attempts"])
        claim["owner"] = owner
        claim["worktree_path"] = record["worktree_path"]
        claim["branch_name"] = record["branch"]
        claim["base_commit"] = record["base_commit"]
        return claim, None

    @staticmethod
    def _validate_lease_ttl(value: Any) -> int | None:
        if isinstance(value, bool) or not isinstance(value, int) or not 15 <= value <= 3600:
            return None
        return value

    @staticmethod
    def _valid_lease_credentials(token: Any, fencing_token: Any) -> bool:
        return (
            isinstance(token, str)
            and re.fullmatch(r"[0-9a-f]{32}", token) is not None
            and isinstance(fencing_token, int)
            and not isinstance(fencing_token, bool)
            and fencing_token > 0
        )

    async def _edit_lease_acquire(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        ttl = self._validate_lease_ttl(arguments.get("ttl_seconds", 120))
        if ttl is None:
            return errors.error("invalid_input", "ttl_seconds must be an integer from 15 to 3600")
        claim, failure = await self._file_lease_claim(repo, arguments)
        if failure:
            return failure
        lease = await repo.edit_lease_acquire(claim, secrets.token_hex(16), ttl)
        if lease["status"] == "conflict":
            return errors.error(
                "conflict",
                f"{claim['file_path']} is leased by task {lease['lease']['task_id']} "
                f"({lease['lease']['owner']}) until {lease['lease']['lease_expires_at']}",
            )
        if lease["status"] != "ok":
            return errors.error("backend_error", lease.get("reason", "could not acquire file lease"))
        return errors.success(lease)

    async def _edit_lease_renew(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        ttl = self._validate_lease_ttl(arguments.get("ttl_seconds", 120))
        if ttl is None:
            return errors.error("invalid_input", "ttl_seconds must be an integer from 15 to 3600")
        if not self._valid_lease_credentials(
            arguments.get("lease_token"), arguments.get("fencing_token")
        ):
            return errors.error("invalid_input", "lease token or fencing token is invalid")
        claim, failure = await self._file_lease_claim(repo, arguments)
        if failure:
            return failure
        lease = await repo.edit_lease_renew(
            claim,
            arguments["lease_token"],
            int(arguments["fencing_token"]),
            ttl,
        )
        if lease["status"] != "ok":
            return errors.error("conflict", "file lease is expired, stale, or owned by another task")
        return errors.success(lease)

    async def _edit_lease_release(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        if not self._valid_lease_credentials(
            arguments.get("lease_token"), arguments.get("fencing_token")
        ):
            return errors.error("invalid_input", "lease token or fencing token is invalid")
        claim, failure = await self._file_lease_claim(repo, arguments)
        if failure:
            return failure
        lease = await repo.edit_lease_release(
            claim,
            arguments["lease_token"],
            int(arguments["fencing_token"]),
        )
        if lease["status"] != "ok":
            return errors.error("conflict", "file lease is expired, stale, or owned by another task")
        return errors.success(lease)

    async def _edit_conflicts(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        attempt = arguments.get("attempt")
        attempt = int(task["attempts"] if attempt is None else attempt)
        record = await repo.worktree_get(task["task_id"], attempt)
        if record is None:
            return errors.error("not_found", "task worktree is not registered")
        claims = await repo.edit_claims_for_task(task["task_id"], attempt)
        overlaps = await repo.edit_claim_conflicts(
            task["task_id"], attempt, record["repository_id"]
        )
        return errors.success({"claims": claims, "overlaps": overlaps})

    async def _edit_history(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        attempt = int(arguments["attempt"])
        if attempt < 1 or attempt > int(task["attempts"]):
            return errors.error("invalid_input", "attempt is outside the task's recorded attempts")
        events = await repo.edit_event_history(
            task["task_id"], attempt, int(arguments.get("limit", 100))
        )
        return errors.success({"task_id": task["task_id"], "attempt": attempt, "events": events})

    async def _edit_claim_release(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        owner = arguments["owner"]
        active_owner = (
            task["status"] == "leased"
            and task["owner"] == owner
            and self._lease_is_active(task.get("lease_until"))
        )
        terminal_owner = task["status"] == "succeeded" and task["owner"] == owner
        if not active_owner and not terminal_owner:
            return errors.error(
                "invalid_input", "edit claims can be released only by their task owner"
            )
        record = await repo.worktree_get(task["task_id"], int(task["attempts"]))
        if record is None:
            return errors.error("not_found", "active task worktree is not registered")
        try:
            file_path = normalize_repo_path(arguments["file_path"])
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        reason = arguments.get("reason", "")
        if not isinstance(reason, str):
            return errors.error("invalid_input", "reason must be a string")
        if terminal_owner:
            if not reason.strip() or len(reason) > 1024:
                return errors.error(
                    "invalid_input",
                    "a 1-1024 character reason is required to release a completed conflict",
                )
            claims = await repo.edit_claims_for_task(
                task["task_id"], int(task["attempts"])
            )
            if not any(
                claim["file_path"] == file_path and claim["state"] == "conflicted"
                for claim in claims
            ):
                return errors.error(
                    "invalid_input", "only a conflicted claim can be released after task success"
                )
        changed = await repo.edit_claim_release_path(
            task["task_id"],
            int(task["attempts"]),
            record["repository_id"],
            owner,
            hashlib.sha256(file_path.encode("utf-8")).hexdigest(),
            {
                "reason": reason.strip(),
                "post_terminal_resolution": bool(terminal_owner),
            },
        )
        if not changed:
            return errors.error("not_found", f"no active edit claim for {file_path}")
        return errors.success({"task_id": task["task_id"], "file_path": file_path, "state": "released"})

    async def _worktree_conflict_check(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        if task["status"] != "succeeded":
            return errors.error(
                "invalid_input", "conflict checks require a successfully completed task"
            )
        attempt = arguments.get("attempt")
        attempt = int(task["attempts"] if attempt is None else attempt)
        record = await repo.worktree_get(task["task_id"], attempt)
        if record is None or record["state"] != "ready":
            return errors.error("not_found", "task worktree is not registered or ready")
        claims = await repo.edit_claims_for_task(task["task_id"], attempt)
        if not claims:
            return errors.error("invalid_input", "task has no committed edit claims")
        if all(claim["state"] == "merged" for claim in claims):
            return errors.success(
                {"task_id": task["task_id"], "attempt": attempt, "status": "already_integrated"}
            )
        if any(claim["state"] == "released" for claim in claims):
            return errors.error(
                "conflict",
                "task branch contains released claims and must be superseded, not auto-integrated",
            )
        try:
            worktree = await asyncio.to_thread(inspect_worktree, record["worktree_path"])
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        if (
            worktree.branch != record["branch"]
            or worktree.head_commit != record["head_commit"]
        ):
            return errors.error(
                "invalid_input",
                "task worktree branch or HEAD changed outside the Octopus worktree tools",
            )
        blockers = integration_blockers(worktree.status)
        if blockers:
            return errors.error(
                "invalid_input",
                "task worktree has uncommitted files before conflict checking: "
                + ", ".join(blockers[:5]),
            )
        try:
            repository = await asyncio.to_thread(ensure_repository, record["repository_root"])
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        target_branch = arguments.get("target_branch") or repository.branch_name
        if not target_branch or len(target_branch) > 128:
            return errors.error(
                "invalid_input",
                "source repository needs a checked-out target branch of at most 128 characters",
            )
        if target_branch != repository.branch_name:
            return errors.error(
                "invalid_input",
                "target_branch must be the checked-out branch and at most 128 characters",
            )
        try:
            merge = await asyncio.to_thread(
                check_merge_conflicts,
                record["repository_root"],
                target_branch,
                record["branch"],
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        active_leases = await repo.edit_active_file_leases(
            record["repository_id"], [claim["file_path_hash"] for claim in claims]
        )
        state = "conflicted" if merge["conflicted"] else "ready_to_merge"
        state_updated = await repo.edit_claim_set_state(
            task["task_id"],
            attempt,
            record["repository_id"],
            state,
            "Octopus conflict checker",
            {"target_branch": target_branch, "conflict_paths": merge["conflict_paths"]},
        )
        if not state_updated:
            current_claims = await repo.edit_claims_for_task(task["task_id"], attempt)
            if current_claims and all(
                claim["state"] == "merged" for claim in current_claims
            ):
                return errors.success(
                    {
                        "task_id": task["task_id"],
                        "attempt": attempt,
                        "status": "already_integrated",
                    }
                )
            return errors.error("conflict", "edit claim state changed during conflict checking")
        return errors.success(
            {
                "task_id": task["task_id"],
                "attempt": attempt,
                "source_branch": record["branch"],
                "target_branch": target_branch,
                "git_conflicted": merge["conflicted"],
                "conflict_paths": merge["conflict_paths"],
                "edit_overlaps": await repo.edit_claim_conflicts(
                    task["task_id"], attempt, record["repository_id"]
                ),
                "active_file_leases": active_leases,
                "can_integrate": not merge["conflicted"] and not active_leases,
            }
        )

    async def _worktree_integration_queue(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        attempt = arguments.get("attempt")
        record = await repo.worktree_get(
            task["task_id"], int(task["attempts"] if attempt is None else attempt)
        )
        if record is None:
            return errors.error("not_found", "task worktree is not registered")
        queue = await self._classified_integration_queue(
            repo, record, int(arguments.get("limit", 100))
        )
        next_eligible = next((item for item in queue if item["eligible"]), None)
        return errors.success({
            "repository_id": record["repository_id"],
            "queue": queue,
            "next_eligible": next_eligible,
        })

    async def _classified_integration_queue(
        self, repo: Repository, record: dict[str, Any], limit: int
    ) -> list[dict[str, Any]]:
        claims = await repo.edit_integration_queue(record["repository_id"], limit)
        return await asyncio.to_thread(
            classify_integration_queue, record["repository_root"], claims
        )

    async def _worktree_integrate(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        if task["status"] != "succeeded":
            return errors.error("invalid_input", "only successful tasks can be integrated")
        owner = arguments["owner"]
        if not isinstance(owner, str) or not owner or len(owner) > 128:
            return errors.error("invalid_input", "owner must be 1-128 characters")
        attempt = int(task["attempts"])
        record = await repo.worktree_get(task["task_id"], attempt)
        if record is None or record["state"] != "ready":
            return errors.error("not_found", "task worktree is not registered or ready")
        claims = await repo.edit_claims_for_task(task["task_id"], attempt)
        if not claims:
            return errors.error("invalid_input", "task has no committed edit claims")
        if all(claim["state"] == "merged" for claim in claims):
            return errors.success({"status": "already_integrated", "task_id": task["task_id"]})
        if any(claim["state"] == "released" for claim in claims):
            return errors.error(
                "conflict",
                "task branch contains released claims and must be superseded, not auto-integrated",
            )
        try:
            worktree = await asyncio.to_thread(
                inspect_worktree, record["worktree_path"]
            )
            if (
                worktree.branch != record["branch"]
                or worktree.head_commit != record["head_commit"]
            ):
                return errors.error(
                    "invalid_input",
                    "task worktree branch or HEAD changed outside the Octopus worktree tools",
                )
            blockers = integration_blockers(worktree.status)
            if blockers:
                return errors.error(
                    "invalid_input",
                    "task worktree has uncommitted files before integration: "
                    + ", ".join(blockers[:5]),
                )
            repository = await asyncio.to_thread(
                ensure_repository, record["repository_root"]
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        target_branch = arguments.get("target_branch") or repository.branch_name
        if (
            not target_branch
            or len(target_branch) > 128
            or target_branch != repository.branch_name
        ):
            return errors.error(
                "invalid_input",
                "target_branch must be the branch currently checked out in the source repository",
            )
        active_leases = await repo.edit_active_file_leases(
            record["repository_id"], [claim["file_path_hash"] for claim in claims]
        )
        if active_leases:
            return errors.error("conflict", "active file leases must be released before integration")
        try:
            merge_check = await asyncio.to_thread(
                check_merge_conflicts,
                record["repository_root"],
                target_branch,
                record["branch"],
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        if merge_check["conflicted"]:
            ready = await repo.edit_claim_set_state(
                task["task_id"],
                attempt,
                record["repository_id"],
                "conflicted",
                owner,
                {"target_branch": target_branch, "conflict_paths": merge_check["conflict_paths"]},
            )
            return errors.error(
                "conflict",
                "Git found merge conflicts in: "
                + (", ".join(merge_check["conflict_paths"]) or "the task branch"),
            )

        # ------------------------------------------------------------------ verification gate
        plan = await repo.plan_get(task["plan_id"])
        verify_cmd = plan.get("verify_cmd") if plan else None
        verify_timeout = (
            plan.get("verify_timeout_seconds") if plan else None
        ) or 300
        verification_scratch: Optional[Path] = None
        if verify_cmd:
            scratch_path = (
                Path(tempfile.gettempdir()).resolve()
                / "cao-octopus-scratch"
                / record["repository_id"][:16]
                / f"verify-{task['task_id']}-{attempt}"
            )
            try:
                scratch_info = await asyncio.to_thread(
                    create_scratch_worktree,
                    record["repository_root"],
                    scratch_path,
                    target_branch,
                    repository.head_commit,
                )
                verification_scratch = scratch_info.path
                # Bring the candidate branch into the scratch worktree so the
                # gate runs against the exact combined state.
                merge_proc = await asyncio.to_thread(
                    subprocess.run,
                    [
                        "git",
                        "-C",
                        str(scratch_info.path),
                        "merge",
                        "--no-commit",
                        "--no-ff",
                        record["branch"],
                    ],
                    capture_output=True,
                    text=True,
                    timeout=verify_timeout,
                )
                if merge_proc.returncode != 0:
                    await repo.task_mark_verification_failed(
                        task["task_id"],
                        owner,
                        merge_proc.returncode,
                        None,
                        merge_proc.stdout,
                        merge_proc.stderr,
                    )
                    return errors.error(
                        "conflict",
                        "verification gate scratch merge failed: "
                        + (merge_proc.stderr.strip() or merge_proc.stdout.strip() or "unknown error"),
                    )
                proc = await asyncio.to_thread(
                    subprocess.run,
                    verify_cmd,
                    shell=True,
                    cwd=str(scratch_info.path),
                    capture_output=True,
                    text=True,
                    timeout=verify_timeout,
                )
                if proc.returncode != 0:
                    await repo.task_mark_verification_failed(
                        task["task_id"],
                        owner,
                        proc.returncode,
                        None,
                        proc.stdout,
                        proc.stderr,
                    )
                    return errors.error(
                        "conflict",
                        "verification gate failed: "
                        + (proc.stderr.strip() or proc.stdout.strip() or "non-zero exit code"),
                    )
            except subprocess.TimeoutExpired as exc:
                await repo.task_mark_verification_failed(
                    task["task_id"],
                    owner,
                    None,
                    verify_timeout,
                    exc.stdout.decode() if isinstance(exc.stdout, bytes) else exc.stdout,
                    exc.stderr.decode() if isinstance(exc.stderr, bytes) else exc.stderr,
                )
                return errors.error(
                    "timeout",
                    f"verification gate timed out after {verify_timeout} seconds",
                )
            finally:
                if verification_scratch is not None:
                    await asyncio.to_thread(
                        remove_scratch_worktree,
                        record["repository_root"],
                        verification_scratch,
                    )

        ready = await repo.edit_claim_set_state(
            task["task_id"],
            attempt,
            record["repository_id"],
            "ready_to_merge",
            owner,
            {"target_branch": target_branch},
        )
        if not ready:
            return errors.error("conflict", "edit claim state changed before integration")
        queue = await self._classified_integration_queue(repo, record, 500)
        first = next((item for item in queue if item["eligible"]), None)
        if (
            first is None
            or not first["same_session"]
            or first["task_id"] != task["task_id"]
            or int(first["attempt"]) != attempt
        ):
            waiting_for = (
                f"{first['task_id']} (session ref {first['session_ref']})"
                if first
                else "an earlier integration claim"
            )
            return errors.error("conflict", f"FIFO integration is waiting for {waiting_for}")

        lock = await repo.integration_lock_acquire(
            record["repository_id"],
            task["task_id"],
            attempt,
            owner,
            target_branch,
            secrets.token_hex(16),
            ttl_seconds=3600,
        )
        if lock["status"] != "ok":
            return errors.error("conflict", "another task is integrating this repository")
        merge_result = None
        outcome: dict[str, Any] | None = None
        released = False
        try:
            queue = await self._classified_integration_queue(repo, record, 500)
            first = next((item for item in queue if item["eligible"]), None)
            if (
                first is None
                or not first["same_session"]
                or first["task_id"] != task["task_id"]
                or int(first["attempt"]) != attempt
            ):
                outcome = errors.error(
                    "conflict", "integration queue changed while acquiring its lock"
                )
            else:
                integrating = await repo.edit_claim_set_state(
                    task["task_id"],
                    attempt,
                    record["repository_id"],
                    "integrating",
                    owner,
                    {"target_branch": target_branch},
                )
                if not integrating:
                    outcome = errors.error(
                        "conflict", "edit claim state changed while acquiring integration lock"
                    )
                else:
                    merge_result = await asyncio.to_thread(
                        integrate_worktree_branch,
                        record["repository_root"],
                        target_branch,
                        record["branch"],
                        "Octopus Integrator",
                        "octopus@localhost",
                    )
                    if merge_result["conflicted"]:
                        await repo.edit_claim_set_state(
                            task["task_id"],
                            attempt,
                            record["repository_id"],
                            "conflicted",
                            owner,
                            {
                                "target_branch": target_branch,
                                "conflict_paths": merge_result["conflict_paths"],
                            },
                        )
                        outcome = errors.error(
                            "conflict",
                            "Git found merge conflicts in: "
                            + (
                                ", ".join(merge_result["conflict_paths"])
                                or "the task branch"
                            ),
                        )
                    else:
                        merged = await repo.edit_claim_set_state(
                            task["task_id"],
                            attempt,
                            record["repository_id"],
                            "merged",
                            owner,
                            {
                                "target_branch": target_branch,
                                "merge_commit": merge_result["head_commit"],
                            },
                        )
                        if not merged:
                            outcome = errors.error(
                                "backend_error",
                                "Git merge succeeded but its edit claims could not be marked merged",
                            )
                        else:
                            outcome = errors.success(
                                {
                                    "task_id": task["task_id"],
                                    "attempt": attempt,
                                    "source_branch": record["branch"],
                                    "target_branch": target_branch,
                                    "merged": bool(merge_result["merged"]),
                                    "merge_commit": merge_result["head_commit"],
                                }
                            )
        finally:
            released = await repo.integration_lock_release(
                record["repository_id"],
                task["task_id"],
                attempt,
                owner,
                lock["lease_token"],
                int(lock["fencing_token"]),
            )
        if not released:
            return errors.error(
                "backend_error",
                "Git integration completed or stopped, but its Dolt integration lock could not be released",
            )
        return outcome or errors.error("backend_error", "integration did not produce an outcome")

    async def _worktree_cleanup(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        if task["status"] not in {"succeeded", "dead"}:
            return errors.error(
                "invalid_input", "worktrees can be cleaned only after a terminal task state"
            )
        selected_attempt = arguments.get("attempt")
        cleanup_attempt = int(
            task["attempts"] if selected_attempt is None else selected_attempt
        )
        claims = await repo.edit_claims_for_task(task["task_id"], cleanup_attempt)
        pending = [
            claim["file_path"]
            for claim in claims
            if claim["state"] in {"in_progress", "ready_to_merge", "conflicted", "integrating"}
        ]
        if pending:
            return errors.error(
                "conflict",
                "integrate or release edit claims before cleaning the worktree: "
                + ", ".join(sorted(set(pending))),
            )
        record = await self._select_worktree(
            repo, arguments["task_id"], arguments.get("attempt")
        )
        if record is None:
            return errors.error("not_found", "worktree not found in this session")
        try:
            await asyncio.to_thread(
                remove_clean_worktree,
                record["repository_root"],
                record["worktree_path"],
            )
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        if not await repo.worktree_mark_removed(
            record["task_id"], record["attempt"]
        ):
            return errors.error(
                "backend_error", "worktree removed but its registry state could not be updated"
            )
        return errors.success(
            {
                "task_id": record["task_id"],
                "attempt": record["attempt"],
                "worktree_path": record["worktree_path"],
                "branch_preserved": record["branch"],
                "state": "removed",
            }
        )

    async def _select_worktree(
        self, repo: Repository, task_id: str, attempt: int | None
    ) -> dict[str, Any] | None:
        if attempt is not None:
            return await repo.worktree_get(task_id, attempt)
        records = await repo.worktree_list(task_id, 1)
        return records[0] if records else None

    @staticmethod
    def _lease_is_active(value: Any) -> bool:
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value)
            except ValueError:
                return False
        if not isinstance(value, datetime):
            return False
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value > datetime.now(timezone.utc)

    @staticmethod
    def _datetime_string(value: Any) -> str | None:
        return value.isoformat() if isinstance(value, datetime) else None

    async def _status(self, repo: Repository, arguments: dict[str, Any]) -> dict[str, Any]:
        data = await repo.status()
        return errors.success(data)

    async def _workflow_summary(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        plan_id = arguments.get("plan_id")
        if plan_id is not None and (
            not isinstance(plan_id, str) or not 1 <= len(plan_id) <= 128
        ):
            return errors.error("invalid_input", "plan_id must be 1-128 characters")
        limit = arguments.get("limit", 100)
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 100:
            return errors.error("invalid_input", "limit must be an integer from 1 to 100")
        working_directory, failure = await self._terminal_working_directory(repo)
        if failure:
            return failure
        try:
            repository = await asyncio.to_thread(inspect_repository, working_directory)
        except WorktreeError as exc:
            return errors.error("invalid_input", str(exc))
        if repository is None:
            return errors.error(
                "not_found",
                f"no Git repository at {working_directory}; call octopus_workspace_start",
            )
        if plan_id is not None and await repo.plan_get(plan_id) is None:
            return errors.error("not_found", f"plan {plan_id} not found in this session")
        tasks = await repo.workflow_tasks(plan_id, limit)
        worktrees = await repo.workflow_worktrees(
            plan_id, repository.repository_id, limit
        )
        verification = await repo.workflow_verification_failures(plan_id, limit)
        queue_rows = await repo.edit_integration_queue(repository.repository_id, limit + 1)
        queue = await asyncio.to_thread(
            classify_integration_queue, repository.root, queue_rows
        )
        return errors.success({
            "session_id": repo.session,
            "plan_id": plan_id,
            "repository_root": str(repository.root),
            "head_commit": repository.head_commit,
            "task_counts": tasks["counts"],
            "tasks": tasks["tasks"],
            "tasks_has_more": tasks["has_more"],
            "worktrees": worktrees["worktrees"],
            "worktrees_has_more": worktrees["has_more"],
            "integration_queue": queue[:limit],
            "integration_queue_has_more": len(queue) > limit,
            "next_eligible": next((item for item in queue if item["eligible"]), None),
            "conflicts": [
                item for item in queue[:limit]
                if item["eligible"] and item["state"] == "conflicted"
            ],
            "verification_failures": verification["events"],
            "verification_failures_has_more": verification["has_more"],
        })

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

    async def _dolt_checkpoint(
        self, repo: Repository, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        plan = await repo.plan_get(arguments["plan_id"])
        if plan is None:
            return errors.error("not_found", "plan not found in this session")
        result = await repo.dolt_checkpoint(arguments["message"])
        if result["status"] == "invalid_input":
            return errors.error("invalid_input", result["reason"])
        return errors.success(
            {
                **result,
                "plan_id": arguments["plan_id"],
                "scope": "shared Dolt branch; includes all pending control-plane changes",
            }
        )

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
        content_hash = arguments.get("content_hash")
        if content_hash is None:
            try:
                content_hash = _content_digest({
                    "plan_id": arguments["plan_id"],
                    "run_id": arguments.get("run_id"),
                    "step_ids": arguments["step_ids"],
                    "recovery_policy": arguments["recovery_policy"],
                    "resolved_inputs": arguments["resolved_inputs"],
                    "verify_cmd": arguments.get("verify_cmd"),
                    "verify_timeout_seconds": arguments.get("verify_timeout_seconds"),
                })
            except (TypeError, ValueError) as exc:
                return errors.error("invalid_input", f"plan content must be JSON: {exc}")
        data = await repo.plan_upsert(
            arguments["plan_id"],
            arguments.get("run_id"),
            int(arguments["expected_version"]),
            arguments["step_ids"],
            arguments["recovery_policy"],
            arguments["resolved_inputs"],
            content_hash,
            arguments.get("verify_cmd"),
            arguments.get("verify_timeout_seconds"),
        )
        if data.get("status") == "invalid_input":
            return errors.error("invalid_input", str(data["reason"]))
        if data.get("status") == "conflict":
            return errors.error(
                "invalid_input",
                f"plan version conflict for {arguments['plan_id']}; expected_version must match the current version",
            )
        return errors.success({**data, "content_hash": content_hash})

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
        content_hash = arguments.get("content_hash")
        if content_hash is None:
            try:
                content_hash = _content_digest(arguments["payload"])
            except (TypeError, ValueError) as exc:
                return errors.error("invalid_input", f"task payload must be JSON: {exc}")
        data = await repo.task_create(
            arguments["task_id"],
            arguments["plan_id"],
            content_hash,
            arguments["payload"],
            arguments.get("parent_task_id"),
        )
        if data.get("status") == "invalid_input":
            return errors.error("invalid_input", str(data["reason"]))
        if data.get("status") == "conflict":
            reason = data.get("reason")
            if reason == "parent_plan_mismatch":
                message = "parent task must belong to the same plan and session"
            elif reason == "invalid_parent_chain":
                message = "parent task hierarchy is invalid"
            elif reason == "task_exists":
                message = f"task {arguments['task_id']} already exists"
            elif reason == "invalid_input":
                message = str(data.get("message", "invalid task input"))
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
        task = await repo.task_get(arguments["task_id"])
        if task is None:
            return errors.error("not_found", "task not found in this session")
        attempt = int(task["attempts"])
        record = await repo.worktree_get(task["task_id"], attempt)
        claims = await repo.edit_claims_for_task(task["task_id"], attempt)
        if arguments["success"]:
            unfinished = [claim["file_path"] for claim in claims if claim["state"] == "in_progress"]
            if unfinished:
                return errors.error(
                    "conflict",
                    "commit or explicitly release edit claims before task success: "
                    + ", ".join(sorted(set(unfinished))),
                )
            if record and claims:
                active_leases = await repo.edit_active_file_leases(
                    record["repository_id"],
                    [claim["file_path_hash"] for claim in claims],
                )
                active_leases = [
                    lease
                    for lease in active_leases
                    if lease["session_id"] == repo.session
                    and lease["task_id"] == task["task_id"]
                    and int(lease["attempt"]) == attempt
                    and lease["owner"] == arguments["owner"]
                ]
                if active_leases:
                    return errors.error(
                        "conflict",
                        "release active file leases before task success: "
                        + ", ".join(sorted({lease["file_path"] for lease in active_leases})),
                    )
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
        if not arguments["success"] and claims and record:
            await repo.edit_claim_set_state(
                task["task_id"],
                attempt,
                record["repository_id"],
                "released",
                arguments["owner"],
                {"reason": arguments["error"] or "task failed"},
            )
            await repo.edit_lease_revoke_task(
                task["task_id"],
                attempt,
                arguments["owner"],
                record["repository_id"],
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
