"""Data access layer for Octopus domain entities.

Plan, task, and claim operations are scoped to one CAO session, identified by
the ``session_id`` (a 32-byte value derived from the terminal's
``session_incarnation_id``). File leases and integration locks are instead
scoped to the local repository so concurrent sessions coordinate safely.
Mutations use compare-and-set / compare-and-swap guards.
"""

import hashlib
import json
from datetime import datetime, timezone
from typing import Any, Optional

import aiomysql

from .db import db

MAX_TASK_ANCESTRY_DEPTH = 64


def _session_bytes(session_id: str) -> bytes:
    """Convert a 32-char hex session incarnation to 32 raw bytes."""
    return bytes.fromhex(session_id)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _is_sha256(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in "0123456789abcdef" for char in value)
    )


class Repository:
    def __init__(self, session_id: str) -> None:
        self.session = session_id
        self.session_bytes = _session_bytes(session_id)

    # ------------------------------------------------------------------ plans

    async def plan_get(self, plan_id: str) -> Optional[dict[str, Any]]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT plan_id, run_id, version, step_ids, recovery_policy,
                           resolved_inputs, content_hash, verify_cmd,
                           verify_timeout_seconds, created_at, updated_at
                    FROM plans
                    WHERE session_id = %s AND plan_id = %s
                    """,
                    (self.session_bytes, plan_id),
                )
                row = await cur.fetchone()
        if row is None:
            return None
        return {
            "session_id": self.session,
            "plan_id": row["plan_id"],
            "run_id": row["run_id"],
            "version": row["version"],
            "step_ids": json.loads(row["step_ids"]) if row["step_ids"] else None,
            "recovery_policy": (
                json.loads(row["recovery_policy"]) if row["recovery_policy"] else None
            ),
            "resolved_inputs": (
                json.loads(row["resolved_inputs"]) if row["resolved_inputs"] else None
            ),
            "content_hash": row["content_hash"],
            "verify_cmd": row["verify_cmd"],
            "verify_timeout_seconds": row["verify_timeout_seconds"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    async def plan_upsert(
        self,
        plan_id: str,
        run_id: Optional[str],
        expected_version: int,
        step_ids: Any,
        recovery_policy: Any,
        resolved_inputs: Any,
        content_hash: str,
        verify_cmd: Optional[str] = None,
        verify_timeout_seconds: Optional[int] = None,
    ) -> dict[str, Any]:
        if not plan_id or len(plan_id) > 128:
            return {"status": "invalid_input", "reason": "plan_id must be 1-128 characters"}
        if expected_version < 0:
            return {
                "status": "invalid_input",
                "reason": "expected_version must be 0 to create or the current positive version to update",
            }
        if not _is_sha256(content_hash):
            return {
                "status": "invalid_input",
                "reason": "content_hash must be a 64-character lowercase SHA-256 digest; generate it with octopus_hash",
            }
        if verify_cmd is not None:
            if not isinstance(verify_cmd, str) or not verify_cmd.strip():
                return {
                    "status": "invalid_input",
                    "reason": "verify_cmd must be a non-empty string when provided",
                }
            if len(verify_cmd) > 4096:
                return {
                    "status": "invalid_input",
                    "reason": "verify_cmd must be at most 4096 characters",
                }
        if verify_timeout_seconds is None:
            verify_timeout_seconds = 300
        if not isinstance(verify_timeout_seconds, int) or isinstance(verify_timeout_seconds, bool):
            return {
                "status": "invalid_input",
                "reason": "verify_timeout_seconds must be an integer",
            }
        if not 1 <= verify_timeout_seconds <= 86400:
            return {
                "status": "invalid_input",
                "reason": "verify_timeout_seconds must be between 1 and 86400",
            }

        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("START TRANSACTION")
                try:
                    if expected_version == 0:
                        await cur.execute(
                            """
                            INSERT IGNORE INTO plans
                                (session_id, plan_id, run_id, version, step_ids,
                                 recovery_policy, resolved_inputs, content_hash,
                                 verify_cmd, verify_timeout_seconds,
                                 created_at, updated_at)
                            VALUES (%s, %s, %s, 1, %s, %s, %s, %s, %s, %s,
                                    UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                            """,
                            (
                                self.session_bytes,
                                plan_id,
                                run_id,
                                _json(step_ids),
                                _json(recovery_policy),
                                _json(resolved_inputs),
                                content_hash,
                                verify_cmd,
                                verify_timeout_seconds,
                            ),
                        )
                        changed = cur.rowcount == 1
                    else:
                        await cur.execute(
                            """
                            UPDATE plans
                            SET run_id = %s, step_ids = %s, recovery_policy = %s,
                                resolved_inputs = %s, content_hash = %s,
                                verify_cmd = %s, verify_timeout_seconds = %s,
                                version = version + 1, updated_at = UTC_TIMESTAMP(6)
                            WHERE session_id = %s AND plan_id = %s AND version = %s
                            """,
                            (
                                run_id,
                                _json(step_ids),
                                _json(recovery_policy),
                                _json(resolved_inputs),
                                content_hash,
                                verify_cmd,
                                verify_timeout_seconds,
                                self.session_bytes,
                                plan_id,
                                expected_version,
                            ),
                        )
                        changed = cur.rowcount == 1

                    if not changed:
                        await cur.execute("ROLLBACK")
                        return {
                            "status": "conflict",
                            "plan_id": plan_id,
                            "expected_version": expected_version,
                        }

                    result = {
                        "status": "ok",
                        "session_id": self.session,
                        "plan_id": plan_id,
                        "version": expected_version + 1,
                        "verify_cmd": verify_cmd,
                        "verify_timeout_seconds": verify_timeout_seconds,
                    }
                    await cur.execute("COMMIT")
                    return result
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    # ------------------------------------------------------------------ tasks

    async def task_list(self, limit: int) -> list[dict[str, Any]]:
        n = max(1, min(limit, 100))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT task_id, plan_id, status, owner, attempts, content_hash,
                           parent_task_id, root_task_id
                    FROM tasks
                    WHERE session_id = %s
                    ORDER BY updated_at DESC, task_id ASC
                    LIMIT %s
                    """,
                    (self.session_bytes, n),
                )
                rows = await cur.fetchall()
        return [
            {
                "task_id": r["task_id"],
                "plan_id": r["plan_id"],
                "status": r["status"],
                "owner": r["owner"],
                "attempts": r["attempts"],
                "content_hash": r["content_hash"],
                "session_id": self.session,
                "parent_task_id": r["parent_task_id"],
                "root_task_id": r["root_task_id"],
            }
            for r in rows
        ]

    async def workflow_tasks(
        self, plan_id: Optional[str], limit: int
    ) -> dict[str, Any]:
        """Return complete task counts and a bounded, recent task sample."""
        scope = "session_id = %s" + (" AND plan_id = %s" if plan_id else "")
        params = (self.session_bytes, plan_id) if plan_id else (self.session_bytes,)
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    f"SELECT status, COUNT(*) AS count FROM tasks WHERE {scope} GROUP BY status",
                    params,
                )
                counts = {row["status"]: row["count"] for row in await cur.fetchall()}
                await cur.execute(
                    f"""SELECT task_id, plan_id, status, owner, attempts, last_error,
                               updated_at FROM tasks WHERE {scope}
                        ORDER BY updated_at DESC, task_id ASC LIMIT %s""",
                    (*params, limit + 1),
                )
                rows = list(await cur.fetchall())
        return {"counts": counts, "tasks": rows[:limit], "has_more": len(rows) > limit}

    async def workflow_worktrees(
        self, plan_id: Optional[str], repository_id: str, limit: int
    ) -> dict[str, Any]:
        scope = "w.session_id = %s AND w.repository_id = %s"
        params: tuple[Any, ...] = (self.session_bytes, repository_id)
        if plan_id:
            scope += " AND t.plan_id = %s"
            params += (plan_id,)
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    f"""SELECT w.task_id, w.attempt, w.repository_id, w.repository_root,
                               w.worktree_path, w.path_hash, w.branch_name,
                               w.base_commit, w.head_commit, w.owner, w.state,
                               w.last_error, w.created_at, w.updated_at
                        FROM worktrees w JOIN tasks t
                          ON t.session_id = w.session_id AND t.task_id = w.task_id
                        WHERE {scope}
                        ORDER BY w.updated_at DESC, w.task_id ASC, w.attempt DESC
                        LIMIT %s""",
                    (*params, limit + 1),
                )
                rows = list(await cur.fetchall())
        return {
            "worktrees": [self._worktree_dict(row) for row in rows[:limit]],
            "has_more": len(rows) > limit,
        }

    async def workflow_verification_failures(
        self, plan_id: Optional[str], limit: int
    ) -> dict[str, Any]:
        scope = "a.session_id = %s AND a.action = 'verification_failed'"
        params: tuple[Any, ...] = (self.session_bytes,)
        if plan_id:
            scope += " AND t.plan_id = %s"
            params += (plan_id,)
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    f"""SELECT a.target AS task_id, a.details_json, a.created_at
                        FROM audit_events a JOIN tasks t
                          ON t.session_id = a.session_id AND t.task_id = a.target
                        WHERE {scope}
                        ORDER BY a.created_at DESC LIMIT %s""",
                    (*params, limit + 1),
                )
                rows = list(await cur.fetchall())
        return {
            "events": [
                {
                    "task_id": row["task_id"],
                    "details": json.loads(row["details_json"]) if row["details_json"] else {},
                    "created_at": row["created_at"],
                }
                for row in rows[:limit]
            ],
            "has_more": len(rows) > limit,
        }

    async def task_get(self, task_id: str) -> Optional[dict[str, Any]]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT task_id, plan_id, status, owner, attempts, content_hash,
                           parent_task_id, root_task_id, available_at, lease_until,
                           payload_json
                    FROM tasks
                    WHERE session_id = %s AND task_id = %s
                    """,
                    (self.session_bytes, task_id),
                )
                row = await cur.fetchone()
        if row is None:
            return None
        payload = row["payload_json"]
        return {
            "task_id": row["task_id"],
            "plan_id": row["plan_id"],
            "status": row["status"],
            "owner": row["owner"],
            "attempts": row["attempts"],
            "content_hash": row["content_hash"],
            "session_id": self.session,
            "parent_task_id": row["parent_task_id"],
            "root_task_id": row["root_task_id"],
            "available_at": row["available_at"],
            "lease_until": row["lease_until"],
            "payload": json.loads(payload) if payload else None,
        }

    async def worktree_get(self, task_id: str, attempt: int) -> Optional[dict[str, Any]]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT task_id, attempt, repository_id, repository_root,
                           worktree_path, path_hash, branch_name, base_commit,
                           head_commit, owner, state, last_error, created_at, updated_at
                    FROM worktrees
                    WHERE session_id = %s AND task_id = %s AND attempt = %s
                    """,
                    (self.session_bytes, task_id, attempt),
                )
                row = await cur.fetchone()
        return self._worktree_dict(row) if row else None

    async def worktree_list(
        self, task_id: Optional[str], limit: int = 100
    ) -> list[dict[str, Any]]:
        n = max(1, min(limit, 500))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                if task_id is None:
                    await cur.execute(
                        """
                        SELECT task_id, attempt, repository_id, repository_root,
                               worktree_path, path_hash, branch_name, base_commit,
                               head_commit, owner, state, last_error, created_at, updated_at
                        FROM worktrees
                        WHERE session_id = %s
                        ORDER BY updated_at DESC, task_id ASC, attempt DESC
                        LIMIT %s
                        """,
                        (self.session_bytes, n),
                    )
                else:
                    await cur.execute(
                        """
                        SELECT task_id, attempt, repository_id, repository_root,
                               worktree_path, path_hash, branch_name, base_commit,
                               head_commit, owner, state, last_error, created_at, updated_at
                        FROM worktrees
                        WHERE session_id = %s AND task_id = %s
                        ORDER BY attempt DESC
                        LIMIT %s
                        """,
                        (self.session_bytes, task_id, n),
                    )
                rows = await cur.fetchall()
        return [self._worktree_dict(row) for row in rows]

    async def worktree_reserve(
        self,
        task_id: str,
        attempt: int,
        repository_id: str,
        repository_root: str,
        worktree_path: str,
        path_hash: str,
        branch_name: str,
        base_commit: str,
        owner: str,
    ) -> dict[str, Any]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT repository_id, repository_root, worktree_path,
                               path_hash, branch_name, base_commit, state
                        FROM worktrees
                        WHERE session_id = %s AND task_id = %s AND attempt = %s
                        FOR UPDATE
                        """,
                        (self.session_bytes, task_id, attempt),
                    )
                    row = await cur.fetchone()
                    if row is not None:
                        expected = (
                            repository_id,
                            repository_root,
                            worktree_path,
                            path_hash,
                            branch_name,
                            base_commit,
                        )
                        actual = (
                            row["repository_id"],
                            row["repository_root"],
                            row["worktree_path"],
                            row["path_hash"],
                            row["branch_name"],
                            row["base_commit"],
                        )
                        if actual != expected or row["state"] == "removed":
                            await cur.execute("ROLLBACK")
                            return {"status": "conflict", "task_id": task_id}
                        if row["state"] != "ready":
                            await cur.execute(
                                """
                                UPDATE worktrees
                                SET owner = %s, state = 'preparing', last_error = NULL,
                                    updated_at = UTC_TIMESTAMP(6)
                                WHERE session_id = %s AND task_id = %s AND attempt = %s
                                """,
                                (owner, self.session_bytes, task_id, attempt),
                            )
                    else:
                        await cur.execute(
                            """
                            INSERT INTO worktrees
                                (session_id, task_id, attempt, repository_id,
                                 repository_root, worktree_path, path_hash,
                                 branch_name, base_commit, owner, state,
                                 created_at, updated_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                                    'preparing', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                            """,
                            (
                                self.session_bytes,
                                task_id,
                                attempt,
                                repository_id,
                                repository_root,
                                worktree_path,
                                path_hash,
                                branch_name,
                                base_commit,
                                owner,
                            ),
                        )
                    await cur.execute("COMMIT")
                    return {"status": "ok"}
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def worktree_mark_ready(
        self, task_id: str, attempt: int, head_commit: str
    ) -> bool:
        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE worktrees
                    SET state = 'ready', head_commit = %s, last_error = NULL,
                        updated_at = UTC_TIMESTAMP(6)
                    WHERE session_id = %s AND task_id = %s AND attempt = %s
                      AND state IN ('preparing', 'ready')
                    """,
                    (head_commit, self.session_bytes, task_id, attempt),
                )
                return cur.rowcount == 1

    async def worktree_mark_error(
        self, task_id: str, attempt: int, message: str
    ) -> None:
        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE worktrees
                    SET state = 'error', last_error = %s,
                        updated_at = UTC_TIMESTAMP(6)
                    WHERE session_id = %s AND task_id = %s AND attempt = %s
                    """,
                    (message[:2048], self.session_bytes, task_id, attempt),
                )

    async def worktree_mark_removed(self, task_id: str, attempt: int) -> bool:
        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE worktrees
                    SET state = 'removed', updated_at = UTC_TIMESTAMP(6)
                    WHERE session_id = %s AND task_id = %s AND attempt = %s
                      AND state = 'ready'
                    """,
                    (self.session_bytes, task_id, attempt),
                )
                return cur.rowcount == 1

    async def worktree_update_head(
        self, task_id: str, attempt: int, head_commit: str
    ) -> bool:
        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE worktrees
                    SET head_commit = %s, updated_at = UTC_TIMESTAMP(6)
                    WHERE session_id = %s AND task_id = %s AND attempt = %s
                      AND state = 'ready'
                    """,
                    (head_commit, self.session_bytes, task_id, attempt),
                )
                return cur.rowcount == 1

    # ------------------------------------------------------ edit coordination

    async def edit_claim_register_many(
        self, claims: list[dict[str, Any]]
    ) -> dict[str, Any]:
        if not claims:
            return {"status": "ok", "claims": []}

        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    registered = []
                    for claim in claims:
                        await cur.execute(
                            """
                            INSERT IGNORE INTO edit_claims
                                (claim_id, session_id, repository_id, task_id, attempt,
                                 file_path, file_path_hash, scope, scope_hash, owner,
                                 worktree_path, branch_name, base_commit, base_blob_sha,
                                 intent_summary, state, created_at, updated_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                                    %s, %s, %s, 'in_progress', UTC_TIMESTAMP(6),
                                    UTC_TIMESTAMP(6))
                            """,
                            (
                                claim["claim_id"],
                                self.session_bytes,
                                claim["repository_id"],
                                claim["task_id"],
                                claim["attempt"],
                                claim["file_path"],
                                claim["file_path_hash"],
                                claim["scope"],
                                claim["scope_hash"],
                                claim["owner"],
                                claim["worktree_path"],
                                claim["branch_name"],
                                claim["base_commit"],
                                claim["base_blob_sha"],
                                claim["intent_summary"],
                            ),
                        )
                        inserted = cur.rowcount == 1
                        await cur.execute(
                            """
                            SELECT claim_id, repository_id, task_id, attempt, file_path,
                                   file_path_hash, scope, owner, worktree_path, branch_name,
                                   base_commit, base_blob_sha, intent_summary, patch_sha,
                                   state, ready_at, created_at, updated_at
                            FROM edit_claims
                            WHERE claim_id = %s
                            FOR UPDATE
                            """,
                            (claim["claim_id"],),
                        )
                        row = await cur.fetchone()
                        if row is None:
                            await cur.execute("ROLLBACK")
                            return {
                                "status": "conflict",
                                "reason": "claim_identity_conflict",
                            }
                        expected = (
                            claim["repository_id"],
                            claim["task_id"],
                            claim["attempt"],
                            claim["file_path"],
                            claim["scope"],
                            claim["owner"],
                            claim["base_commit"],
                        )
                        actual = (
                            row["repository_id"],
                            row["task_id"],
                            row["attempt"],
                            row["file_path"],
                            row["scope"],
                            row["owner"],
                            row["base_commit"],
                        )
                        if expected != actual:
                            await cur.execute("ROLLBACK")
                            return {
                                "status": "conflict",
                                "reason": "claim_identity_conflict",
                            }
                        if not inserted and row["state"] == "released":
                            await cur.execute(
                                """
                                UPDATE edit_claims
                                SET state = 'in_progress', patch_sha = NULL, ready_at = NULL,
                                    updated_at = UTC_TIMESTAMP(6)
                                WHERE claim_id = %s AND state = 'released'
                                """,
                                (claim["claim_id"],),
                            )
                            row["state"] = "in_progress"
                            row["patch_sha"] = None
                            row["ready_at"] = None
                            await self._insert_edit_event(
                                cur,
                                claim,
                                "claim_reopened",
                                {"scope": claim["scope"]},
                            )
                        elif inserted:
                            await self._insert_edit_event(
                                cur,
                                claim,
                                "claim_registered",
                                {
                                    "scope": claim["scope"],
                                    "base_commit": claim["base_commit"],
                                    "base_blob_sha": claim["base_blob_sha"],
                                },
                            )
                        registered.append(self._edit_claim_dict(row))

                    await cur.execute("COMMIT")
                    return {"status": "ok", "claims": registered}
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_claims_for_task(
        self, task_id: str, attempt: int
    ) -> list[dict[str, Any]]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT claim_id, repository_id, task_id, attempt, file_path,
                           file_path_hash, scope, owner, worktree_path, branch_name,
                           base_commit, base_blob_sha, intent_summary, patch_sha,
                           state, ready_at, created_at, updated_at
                    FROM edit_claims
                    WHERE session_id = %s AND task_id = %s AND attempt = %s
                    ORDER BY file_path, scope
                    """,
                    (self.session_bytes, task_id, attempt),
                )
                rows = await cur.fetchall()
        return [self._edit_claim_dict(row) for row in rows]

    async def edit_event_history(
        self, task_id: str, attempt: int, limit: int = 100
    ) -> list[dict[str, Any]]:
        n = max(1, min(limit, 500))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT event_id, claim_id, file_path, actor, action,
                           details_json, created_at
                    FROM edit_claim_events
                    WHERE session_id = %s AND task_id = %s AND attempt = %s
                    ORDER BY event_id
                    LIMIT %s
                    """,
                    (self.session_bytes, task_id, attempt, n),
                )
                rows = await cur.fetchall()
        return [
            {
                "event_id": row["event_id"],
                "claim_id": row["claim_id"],
                "file_path": row["file_path"],
                "actor": row["actor"],
                "action": row["action"],
                "details": (
                    json.loads(row["details_json"])
                    if isinstance(row["details_json"], str)
                    else row["details_json"]
                ),
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    async def edit_claim_conflicts(
        self, task_id: str, attempt: int, repository_id: str
    ) -> list[dict[str, Any]]:
        active_states = ("in_progress", "ready_to_merge", "conflicted", "integrating")
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT a.session_id AS a_session_id, a.claim_id AS a_claim_id,
                           a.task_id AS a_task_id, a.attempt AS a_attempt,
                           a.file_path AS a_file_path, a.scope AS a_scope,
                           a.owner AS a_owner, a.branch_name AS a_branch_name,
                           a.base_blob_sha AS a_base_blob_sha, a.state AS a_state,
                           b.session_id AS b_session_id, b.claim_id AS b_claim_id,
                           b.task_id AS b_task_id, b.attempt AS b_attempt,
                           b.file_path AS b_file_path, b.scope AS b_scope,
                           b.owner AS b_owner, b.branch_name AS b_branch_name,
                           b.base_blob_sha AS b_base_blob_sha, b.state AS b_state
                    FROM edit_claims a
                    JOIN edit_claims b
                      ON a.repository_id = b.repository_id
                     AND a.file_path_hash = b.file_path_hash
                     AND a.claim_id < b.claim_id
                    WHERE a.repository_id = %s AND b.repository_id = %s
                      AND NOT (a.session_id = b.session_id AND a.task_id = b.task_id
                               AND a.attempt = b.attempt)
                      AND ((a.session_id = %s AND a.task_id = %s AND a.attempt = %s)
                        OR (b.session_id = %s AND b.task_id = %s AND b.attempt = %s))
                      AND a.state IN (%s, %s, %s, %s)
                      AND b.state IN (%s, %s, %s, %s)
                    ORDER BY a.file_path, a.created_at, b.created_at
                    """,
                    (
                        repository_id,
                        repository_id,
                        self.session_bytes,
                        task_id,
                        attempt,
                        self.session_bytes,
                        task_id,
                        attempt,
                        *active_states,
                        *active_states,
                    ),
                )
                rows = await cur.fetchall()

        conflicts = []
        for row in rows:
            a_is_current = (
                row["a_session_id"] == self.session_bytes
                and row["a_task_id"] == task_id
                and row["a_attempt"] == attempt
            )
            current_prefix, other_prefix = (
                ("a", "b") if a_is_current else ("b", "a")
            )
            current_scope = row[f"{current_prefix}_scope"]
            other_scope = row[f"{other_prefix}_scope"]
            conflicts.append(
                {
                    "file_path": row[f"{current_prefix}_file_path"],
                    "claim": {
                        "same_session": (
                            row[f"{current_prefix}_session_id"] == self.session_bytes
                        ),
                        "claim_id": row[f"{current_prefix}_claim_id"],
                        "task_id": row[f"{current_prefix}_task_id"],
                        "attempt": row[f"{current_prefix}_attempt"],
                        "scope": current_scope,
                        "owner": row[f"{current_prefix}_owner"],
                        "branch": row[f"{current_prefix}_branch_name"],
                        "state": row[f"{current_prefix}_state"],
                    },
                    "other": {
                        "same_session": (
                            row[f"{other_prefix}_session_id"] == self.session_bytes
                        ),
                        "claim_id": row[f"{other_prefix}_claim_id"],
                        "task_id": row[f"{other_prefix}_task_id"],
                        "attempt": row[f"{other_prefix}_attempt"],
                        "scope": other_scope,
                        "owner": row[f"{other_prefix}_owner"],
                        "branch": row[f"{other_prefix}_branch_name"],
                        "state": row[f"{other_prefix}_state"],
                    },
                    "scope_overlap": (
                        current_scope == "*" or other_scope == "*" or current_scope == other_scope
                    ),
                    "base_content_same": (
                        row[f"{current_prefix}_base_blob_sha"]
                        == row[f"{other_prefix}_base_blob_sha"]
                    ),
                }
            )
        return conflicts

    async def edit_claim_mark_ready(
        self,
        task_id: str,
        attempt: int,
        owner: str,
        repository_id: str,
        file_path: str,
        file_path_hash: str,
        patch_sha: str,
    ) -> bool:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        UPDATE edit_claims
                        SET patch_sha = %s, state = 'ready_to_merge',
                            ready_at = COALESCE(ready_at, UTC_TIMESTAMP(6)),
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE session_id = %s AND repository_id = %s AND task_id = %s
                          AND attempt = %s AND owner = %s AND file_path_hash = %s
                          AND state IN ('in_progress', 'ready_to_merge', 'conflicted')
                        """,
                        (
                            patch_sha,
                            self.session_bytes,
                            repository_id,
                            task_id,
                            attempt,
                            owner,
                            file_path_hash,
                        ),
                    )
                    if cur.rowcount == 0:
                        await cur.execute("ROLLBACK")
                        return False
                    await self._insert_edit_event(
                        cur,
                        {
                            "repository_id": repository_id,
                            "task_id": task_id,
                            "attempt": attempt,
                            "owner": owner,
                            "file_path": file_path,
                        },
                        "claim_ready_to_merge",
                        {"patch_sha": patch_sha},
                    )
                    await cur.execute("COMMIT")
                    return True
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_claim_set_state(
        self,
        task_id: str,
        attempt: int,
        repository_id: str,
        state: str,
        actor: str,
        details: dict[str, Any] | None = None,
    ) -> bool:
        allowed = {"ready_to_merge", "conflicted", "integrating", "merged", "released"}
        if state not in allowed:
            raise ValueError(f"unsupported edit claim state: {state}")
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT claim_id, file_path
                        FROM edit_claims
                        WHERE session_id = %s AND repository_id = %s AND task_id = %s
                          AND attempt = %s
                          AND state IN ('in_progress', 'ready_to_merge', 'conflicted', 'integrating')
                        FOR UPDATE
                        """,
                        (self.session_bytes, repository_id, task_id, attempt),
                    )
                    rows = await cur.fetchall()
                    if not rows:
                        await cur.execute("ROLLBACK")
                        return False
                    await cur.execute(
                        """
                        UPDATE edit_claims
                        SET state = %s,
                            ready_at = CASE WHEN %s IN
                                ('ready_to_merge', 'conflicted', 'integrating')
                                THEN COALESCE(ready_at, UTC_TIMESTAMP(6))
                                ELSE ready_at END,
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE session_id = %s AND repository_id = %s AND task_id = %s
                          AND attempt = %s
                          AND state IN ('in_progress', 'ready_to_merge', 'conflicted', 'integrating')
                        """,
                        (
                            state,
                            state,
                            self.session_bytes,
                            repository_id,
                            task_id,
                            attempt,
                        ),
                    )
                    for row in rows:
                        await self._insert_edit_event(
                            cur,
                            {
                                "repository_id": repository_id,
                                "task_id": task_id,
                                "attempt": attempt,
                                "owner": actor,
                                "file_path": row["file_path"],
                                "claim_id": row["claim_id"],
                            },
                            f"claim_{state}",
                            details or {},
                        )
                    await cur.execute("COMMIT")
                    return True
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_claim_release_path(
        self,
        task_id: str,
        attempt: int,
        repository_id: str,
        owner: str,
        file_path_hash: str,
        details: dict[str, Any] | None = None,
    ) -> bool:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT claim_id, file_path
                        FROM edit_claims
                        WHERE session_id = %s AND repository_id = %s AND task_id = %s
                          AND attempt = %s AND owner = %s AND file_path_hash = %s
                          AND state IN ('in_progress', 'ready_to_merge', 'conflicted')
                        FOR UPDATE
                        """,
                        (
                            self.session_bytes,
                            repository_id,
                            task_id,
                            attempt,
                            owner,
                            file_path_hash,
                        ),
                    )
                    rows = await cur.fetchall()
                    if not rows:
                        await cur.execute("ROLLBACK")
                        return False
                    await cur.execute(
                        """
                        UPDATE edit_claims
                        SET state = 'released', updated_at = UTC_TIMESTAMP(6)
                        WHERE session_id = %s AND repository_id = %s AND task_id = %s
                          AND attempt = %s AND owner = %s AND file_path_hash = %s
                        """,
                        (
                            self.session_bytes,
                            repository_id,
                            task_id,
                            attempt,
                            owner,
                            file_path_hash,
                        ),
                    )
                    for row in rows:
                        await self._insert_edit_event(
                            cur,
                            {
                                "repository_id": repository_id,
                                "task_id": task_id,
                                "attempt": attempt,
                                "owner": owner,
                                "file_path": row["file_path"],
                                "claim_id": row["claim_id"],
                            },
                            "claim_released",
                            details or {},
                        )
                    await cur.execute("COMMIT")
                    return True
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_integration_queue(
        self, repository_id: str, limit: int = 100
    ) -> list[dict[str, Any]]:
        n = max(1, min(limit, 500))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT c.session_id, c.claim_id, c.task_id, c.attempt,
                           c.file_path, c.scope, c.owner, c.branch_name,
                           c.state, c.ready_at, c.patch_sha,
                           t.status AS task_status, t.attempts AS task_attempts,
                           w.head_commit AS worktree_head,
                           w.branch_name AS worktree_branch,
                           w.state AS worktree_state
                    FROM edit_claims c
                    LEFT JOIN tasks t
                      ON t.session_id = c.session_id AND t.task_id = c.task_id
                    LEFT JOIN worktrees w
                      ON w.session_id = c.session_id AND w.task_id = c.task_id
                     AND w.attempt = c.attempt
                    WHERE c.repository_id = %s
                      AND c.state IN ('ready_to_merge', 'conflicted', 'integrating')
                    ORDER BY c.ready_at, c.claim_id
                    LIMIT %s
                    """,
                    (repository_id, n),
                )
                rows = await cur.fetchall()
        return [
            {
                "same_session": row["session_id"] == self.session_bytes,
                "session_ref": hashlib.sha256(bytes(row["session_id"])).hexdigest()[:12],
                "claim_id": row["claim_id"],
                "task_id": row["task_id"],
                "attempt": row["attempt"],
                "file_path": row["file_path"],
                "scope": row["scope"],
                "owner": row["owner"],
                "branch": row["branch_name"],
                "state": row["state"],
                "ready_at": row["ready_at"],
                "patch_sha": row["patch_sha"],
                "task_status": row["task_status"],
                "task_attempts": row["task_attempts"],
                "worktree_head": row["worktree_head"],
                "worktree_branch": row["worktree_branch"],
                "worktree_state": row["worktree_state"],
            }
            for row in rows
        ]

    async def edit_active_file_leases(
        self, repository_id: str, file_path_hashes: list[str]
    ) -> list[dict[str, Any]]:
        if not file_path_hashes:
            return []
        placeholders = ", ".join(["%s"] * len(file_path_hashes))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    f"""
                    SELECT session_id, repository_id, file_path, file_path_hash,
                           task_id, attempt, owner, worktree_path, branch_name,
                           base_commit, lease_expires_at
                    FROM file_leases
                    WHERE repository_id = %s AND file_path_hash IN ({placeholders})
                      AND state = 'active' AND lease_expires_at > UTC_TIMESTAMP(6)
                    """,
                    (repository_id, *file_path_hashes),
                )
                rows = await cur.fetchall()
        return [
            {
                "session_id": (
                    self.session
                    if row["session_id"] == self.session_bytes
                    else bytes(row["session_id"]).hex()
                ),
                "repository_id": row["repository_id"],
                "file_path": row["file_path"],
                "task_id": row["task_id"],
                "attempt": row["attempt"],
                "owner": row["owner"],
                "branch": row["branch_name"],
                "lease_expires_at": row["lease_expires_at"],
            }
            for row in rows
        ]

    async def edit_lease_acquire(
        self, claim: dict[str, Any], lease_token: str, ttl_seconds: int
    ) -> dict[str, Any]:
        repository_id = claim["repository_id"]
        path_hash = claim["file_path_hash"]
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        INSERT IGNORE INTO file_leases
                            (session_id, repository_id, file_path, file_path_hash,
                             task_id, attempt, owner, worktree_path, branch_name,
                             base_commit, base_blob_sha, intent_summary, lease_token,
                             fencing_token, lease_expires_at, state, created_at, updated_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                                %s, 0, UTC_TIMESTAMP(6), 'expired', UTC_TIMESTAMP(6),
                                UTC_TIMESTAMP(6))
                        """,
                        (
                            self.session_bytes,
                            repository_id,
                            claim["file_path"],
                            path_hash,
                            claim["task_id"],
                            claim["attempt"],
                            claim["owner"],
                            claim["worktree_path"],
                            claim["branch_name"],
                            claim["base_commit"],
                            claim["base_blob_sha"],
                            claim["intent_summary"],
                            "0" * 32,
                        ),
                    )
                    await cur.execute(
                        """
                        SELECT session_id, task_id, attempt, owner, lease_token,
                               fencing_token, lease_expires_at,
                               lease_expires_at > UTC_TIMESTAMP(6) AS active
                        FROM file_leases
                        WHERE repository_id = %s AND file_path_hash = %s
                        FOR UPDATE
                        """,
                        (repository_id, path_hash),
                    )
                    row = await cur.fetchone()
                    if row is None:
                        await cur.execute("ROLLBACK")
                        return {"status": "error", "reason": "lease_row_missing"}

                    same_owner = (
                        row["session_id"] == self.session_bytes
                        and row["task_id"] == claim["task_id"]
                        and row["attempt"] == claim["attempt"]
                        and row["owner"] == claim["owner"]
                    )
                    if row["active"] and not same_owner:
                        await cur.execute("ROLLBACK")
                        return {
                            "status": "conflict",
                            "reason": "file_already_leased",
                            "lease": {
                                "task_id": row["task_id"],
                                "attempt": row["attempt"],
                                "owner": row["owner"],
                                "lease_expires_at": row["lease_expires_at"],
                            },
                        }

                    if row["active"]:
                        token = row["lease_token"]
                        fencing_token = int(row["fencing_token"])
                        action = "lease_renewed"
                    else:
                        token = lease_token
                        fencing_token = int(row["fencing_token"]) + 1
                        action = (
                            "lease_reclaimed"
                            if int(row["fencing_token"]) > 0
                            else "lease_acquired"
                        )
                    await cur.execute(
                        """
                        UPDATE file_leases
                        SET session_id = %s, task_id = %s, attempt = %s, owner = %s,
                            worktree_path = %s, branch_name = %s, base_commit = %s,
                            base_blob_sha = %s, intent_summary = %s, lease_token = %s,
                            fencing_token = %s,
                            lease_expires_at = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL %s SECOND),
                            state = 'active', updated_at = UTC_TIMESTAMP(6)
                        WHERE repository_id = %s AND file_path_hash = %s
                        """,
                        (
                            self.session_bytes,
                            claim["task_id"],
                            claim["attempt"],
                            claim["owner"],
                            claim["worktree_path"],
                            claim["branch_name"],
                            claim["base_commit"],
                            claim["base_blob_sha"],
                            claim["intent_summary"],
                            token,
                            fencing_token,
                            ttl_seconds,
                            repository_id,
                            path_hash,
                        ),
                    )
                    await self._insert_edit_event(
                        cur,
                        claim,
                        action,
                        {"fencing_token": fencing_token, "ttl_seconds": ttl_seconds},
                    )
                    await cur.execute(
                        """
                        SELECT lease_expires_at
                        FROM file_leases
                        WHERE repository_id = %s AND file_path_hash = %s
                        """,
                        (repository_id, path_hash),
                    )
                    expiry = await cur.fetchone()
                    await cur.execute("COMMIT")
                    return {
                        "status": "ok",
                        "file_path": claim["file_path"],
                        "lease_token": token,
                        "fencing_token": fencing_token,
                        "lease_expires_at": expiry["lease_expires_at"],
                        "reused": bool(row["active"]),
                    }
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_lease_renew(
        self,
        claim: dict[str, Any],
        lease_token: str,
        fencing_token: int,
        ttl_seconds: int,
    ) -> dict[str, Any]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT lease_token, fencing_token, lease_expires_at,
                               lease_expires_at > UTC_TIMESTAMP(6) AS active
                        FROM file_leases
                        WHERE repository_id = %s AND file_path_hash = %s
                          AND session_id = %s AND task_id = %s AND attempt = %s
                          AND owner = %s
                        FOR UPDATE
                        """,
                        (
                            claim["repository_id"],
                            claim["file_path_hash"],
                            self.session_bytes,
                            claim["task_id"],
                            claim["attempt"],
                            claim["owner"],
                        ),
                    )
                    row = await cur.fetchone()
                    if (
                        row is None
                        or not row["active"]
                        or row["lease_token"] != lease_token
                        or int(row["fencing_token"]) != fencing_token
                    ):
                        await cur.execute("ROLLBACK")
                        return {"status": "conflict", "reason": "stale_lease"}
                    await cur.execute(
                        """
                        UPDATE file_leases
                        SET lease_expires_at = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL %s SECOND),
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE repository_id = %s AND file_path_hash = %s
                        """,
                        (
                            ttl_seconds,
                            claim["repository_id"],
                            claim["file_path_hash"],
                        ),
                    )
                    await self._insert_edit_event(
                        cur,
                        claim,
                        "lease_renewed",
                        {"fencing_token": fencing_token, "ttl_seconds": ttl_seconds},
                    )
                    await cur.execute(
                        """
                        SELECT lease_expires_at FROM file_leases
                        WHERE repository_id = %s AND file_path_hash = %s
                        """,
                        (claim["repository_id"], claim["file_path_hash"]),
                    )
                    expiry = await cur.fetchone()
                    await cur.execute("COMMIT")
                    return {
                        "status": "ok",
                        "file_path": claim["file_path"],
                        "lease_token": lease_token,
                        "fencing_token": fencing_token,
                        "lease_expires_at": expiry["lease_expires_at"],
                    }
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_lease_release(
        self, claim: dict[str, Any], lease_token: str, fencing_token: int
    ) -> dict[str, Any]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT lease_token, fencing_token, lease_expires_at,
                               lease_expires_at > UTC_TIMESTAMP(6) AS active
                        FROM file_leases
                        WHERE repository_id = %s AND file_path_hash = %s
                          AND session_id = %s AND task_id = %s AND attempt = %s
                          AND owner = %s
                        FOR UPDATE
                        """,
                        (
                            claim["repository_id"],
                            claim["file_path_hash"],
                            self.session_bytes,
                            claim["task_id"],
                            claim["attempt"],
                            claim["owner"],
                        ),
                    )
                    row = await cur.fetchone()
                    if (
                        row is None
                        or not row["active"]
                        or row["lease_token"] != lease_token
                        or int(row["fencing_token"]) != fencing_token
                    ):
                        await cur.execute("ROLLBACK")
                        return {"status": "conflict", "reason": "stale_lease"}
                    await cur.execute(
                        """
                        UPDATE file_leases
                        SET state = 'released', lease_expires_at = UTC_TIMESTAMP(6),
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE repository_id = %s AND file_path_hash = %s
                        """,
                        (
                            claim["repository_id"],
                            claim["file_path_hash"],
                        ),
                    )
                    await self._insert_edit_event(
                        cur,
                        claim,
                        "lease_released",
                        {"fencing_token": fencing_token},
                    )
                    await cur.execute("COMMIT")
                    return {"status": "ok", "file_path": claim["file_path"]}
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_lease_revoke_task(
        self,
        task_id: str,
        attempt: int,
        owner: str,
        repository_id: str,
    ) -> int:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT file_path, file_path_hash, fencing_token
                        FROM file_leases
                        WHERE session_id = %s AND repository_id = %s AND task_id = %s
                          AND attempt = %s AND owner = %s AND state = 'active'
                          AND lease_expires_at > UTC_TIMESTAMP(6)
                        FOR UPDATE
                        """,
                        (
                            self.session_bytes,
                            repository_id,
                            task_id,
                            attempt,
                            owner,
                        ),
                    )
                    rows = await cur.fetchall()
                    await cur.execute(
                        """
                        UPDATE file_leases
                        SET state = 'released', lease_expires_at = UTC_TIMESTAMP(6),
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE session_id = %s AND repository_id = %s AND task_id = %s
                          AND attempt = %s AND owner = %s AND state = 'active'
                        """,
                        (
                            self.session_bytes,
                            repository_id,
                            task_id,
                            attempt,
                            owner,
                        ),
                    )
                    for row in rows:
                        await self._insert_edit_event(
                            cur,
                            {
                                "repository_id": repository_id,
                                "task_id": task_id,
                                "attempt": attempt,
                                "owner": owner,
                                "file_path": row["file_path"],
                            },
                            "lease_revoked_task_terminal",
                            {"fencing_token": row["fencing_token"]},
                        )
                    await cur.execute("COMMIT")
                    return len(rows)
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def edit_commit_guard(
        self,
        repository_id: str,
        task_id: str,
        attempt: int,
        owner: str,
        paths: list[dict[str, str]],
        lease_tokens: dict[str, str],
        fencing_tokens: dict[str, int],
        required_lease_paths: set[str],
    ) -> dict[str, Any]:
        hashes = [path["file_path_hash"] for path in paths]
        if not hashes:
            return {"status": "conflict", "reason": "no_commit_paths"}
        placeholders = ", ".join(["%s"] * len(hashes))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        f"""
                        SELECT session_id, file_path, file_path_hash, task_id, attempt,
                               owner, lease_token, fencing_token, lease_expires_at
                        FROM file_leases
                        WHERE repository_id = %s AND file_path_hash IN ({placeholders})
                          AND state = 'active' AND lease_expires_at > UTC_TIMESTAMP(6)
                        FOR UPDATE
                        """,
                        (repository_id, *hashes),
                    )
                    rows = await cur.fetchall()
                    by_hash = {row["file_path_hash"]: row for row in rows}
                    for path in paths:
                        lease = by_hash.get(path["file_path_hash"])
                        if lease is None:
                            if path["file_path"] in required_lease_paths:
                                await cur.execute("ROLLBACK")
                                return {
                                    "status": "conflict",
                                    "reason": "required_file_lease_missing",
                                    "file_path": path["file_path"],
                                }
                            continue
                        token = lease_tokens.get(path["file_path"])
                        fence = fencing_tokens.get(path["file_path"])
                        is_owner = (
                            lease["session_id"] == self.session_bytes
                            and lease["task_id"] == task_id
                            and lease["attempt"] == attempt
                            and lease["owner"] == owner
                        )
                        if (
                            not is_owner
                            or token != lease["lease_token"]
                            or fence is None
                            or int(fence) != int(lease["fencing_token"])
                        ):
                            await cur.execute("ROLLBACK")
                            return {
                                "status": "conflict",
                                "reason": "file_lease_required",
                                "file_path": path["file_path"],
                                "lease": {
                                    "task_id": lease["task_id"],
                                    "attempt": lease["attempt"],
                                    "owner": lease["owner"],
                                    "lease_expires_at": lease["lease_expires_at"],
                                },
                            }
                    for lease in rows:
                        await cur.execute(
                            """
                            UPDATE file_leases
                            SET lease_expires_at = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 3600 SECOND),
                                updated_at = UTC_TIMESTAMP(6)
                            WHERE repository_id = %s AND file_path_hash = %s
                              AND lease_token = %s AND fencing_token = %s
                            """,
                            (
                                repository_id,
                                lease["file_path_hash"],
                                lease["lease_token"],
                                lease["fencing_token"],
                            ),
                        )
                        await self._insert_edit_event(
                            cur,
                            {
                                "repository_id": repository_id,
                                "task_id": task_id,
                                "attempt": attempt,
                                "owner": owner,
                                "file_path": lease["file_path"],
                            },
                            "lease_extended_for_commit",
                            {"fencing_token": lease["fencing_token"]},
                        )
                    await cur.execute("COMMIT")
                    return {"status": "ok"}
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def integration_lock_acquire(
        self,
        repository_id: str,
        task_id: str,
        attempt: int,
        owner: str,
        target_branch: str,
        lease_token: str,
        ttl_seconds: int = 120,
    ) -> dict[str, Any]:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        INSERT IGNORE INTO integration_locks
                            (repository_id, session_id, task_id, owner, target_branch,
                             lease_token, fencing_token, lease_expires_at, updated_at)
                        VALUES (%s, %s, %s, %s, %s, %s, 0, UTC_TIMESTAMP(6),
                                UTC_TIMESTAMP(6))
                        """,
                        (
                            repository_id,
                            self.session_bytes,
                            task_id,
                            owner,
                            target_branch,
                            "0" * 32,
                        ),
                    )
                    await cur.execute(
                        """
                        SELECT session_id, task_id, owner, target_branch, lease_token,
                               fencing_token, lease_expires_at,
                               lease_expires_at > UTC_TIMESTAMP(6) AS active
                        FROM integration_locks
                        WHERE repository_id = %s
                        FOR UPDATE
                        """,
                        (repository_id,),
                    )
                    row = await cur.fetchone()
                    if row is None:
                        await cur.execute("ROLLBACK")
                        return {"status": "error", "reason": "integration_lock_missing"}
                    same_owner = (
                        row["session_id"] == self.session_bytes
                        and row["task_id"] == task_id
                        and row["owner"] == owner
                    )
                    if row["active"] and not same_owner:
                        await cur.execute("ROLLBACK")
                        return {
                            "status": "conflict",
                            "reason": "integration_in_progress",
                            "owner": row["owner"],
                            "task_id": row["task_id"],
                            "lease_expires_at": row.get("lease_expires_at"),
                        }
                    token = row["lease_token"] if row["active"] else lease_token
                    fencing = int(row["fencing_token"]) + (
                        0 if row["active"] else 1
                    )
                    await cur.execute(
                        """
                        UPDATE integration_locks
                        SET session_id = %s, task_id = %s, owner = %s,
                            target_branch = %s, lease_token = %s, fencing_token = %s,
                            lease_expires_at = DATE_ADD(UTC_TIMESTAMP(6), INTERVAL %s SECOND),
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE repository_id = %s
                        """,
                        (
                            self.session_bytes,
                            task_id,
                            owner,
                            target_branch,
                            token,
                            fencing,
                            ttl_seconds,
                            repository_id,
                        ),
                    )
                    await self._insert_edit_event(
                        cur,
                        {
                            "repository_id": repository_id,
                            "task_id": task_id,
                            "attempt": attempt,
                            "owner": owner,
                            "file_path": "*",
                        },
                        "integration_lock_acquired",
                        {
                            "target_branch": target_branch,
                            "fencing_token": fencing,
                            "ttl_seconds": ttl_seconds,
                        },
                    )
                    await cur.execute("COMMIT")
                    return {
                        "status": "ok",
                        "lease_token": token,
                        "fencing_token": fencing,
                    }
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def integration_lock_release(
        self,
        repository_id: str,
        task_id: str,
        attempt: int,
        owner: str,
        lease_token: str,
        fencing_token: int,
    ) -> bool:
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        UPDATE integration_locks
                        SET lease_expires_at = UTC_TIMESTAMP(6), updated_at = UTC_TIMESTAMP(6)
                        WHERE repository_id = %s AND session_id = %s AND task_id = %s
                          AND owner = %s AND lease_token = %s AND fencing_token = %s
                          AND lease_expires_at > UTC_TIMESTAMP(6)
                        """,
                        (
                            repository_id,
                            self.session_bytes,
                            task_id,
                            owner,
                            lease_token,
                            fencing_token,
                        ),
                    )
                    released = cur.rowcount == 1
                    if released:
                        await self._insert_edit_event(
                            cur,
                            {
                                "repository_id": repository_id,
                                "task_id": task_id,
                                "attempt": attempt,
                                "owner": owner,
                                "file_path": "*",
                            },
                            "integration_lock_released",
                            {"fencing_token": fencing_token},
                        )
                    await cur.execute("COMMIT")
                    return released
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def dolt_checkpoint(self, message: str) -> dict[str, Any]:
        if not isinstance(message, str) or not message.strip() or len(message) > 256:
            return {
                "status": "invalid_input",
                "reason": "message must be 1-256 characters",
            }
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    "CALL DOLT_COMMIT('-A', '-m', %s, '--skip-empty')",
                    (message.strip(),),
                )
                row = await cur.fetchone()
                while await cur.nextset():
                    pass
        if row and row.get("hash"):
            return {"status": "ok", "commit_hash": row["hash"], "message": message.strip()}
        return {"status": "no_changes", "commit_hash": None, "message": message.strip()}

    async def _insert_edit_event(
        self,
        cur: Any,
        claim: dict[str, Any],
        action: str,
        details: dict[str, Any],
    ) -> None:
        await cur.execute(
            """
            INSERT INTO edit_claim_events
                (session_id, repository_id, task_id, attempt, claim_id, file_path,
                 actor, action, details_json, created_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6))
            """,
            (
                self.session_bytes,
                claim["repository_id"],
                claim["task_id"],
                claim["attempt"],
                claim.get("claim_id"),
                claim["file_path"],
                claim["owner"],
                action,
                _json(details),
            ),
        )

    @staticmethod
    def _edit_claim_dict(row: dict[str, Any]) -> dict[str, Any]:
        return {
            "claim_id": row["claim_id"],
            "repository_id": row["repository_id"],
            "task_id": row["task_id"],
            "attempt": row["attempt"],
            "file_path": row["file_path"],
            "file_path_hash": row["file_path_hash"],
            "scope": row["scope"],
            "owner": row["owner"],
            "worktree_path": row["worktree_path"],
            "branch": row["branch_name"],
            "base_commit": row["base_commit"],
            "base_blob_sha": row["base_blob_sha"],
            "intent_summary": row["intent_summary"],
            "patch_sha": row["patch_sha"],
            "state": row["state"],
            "ready_at": row["ready_at"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    @staticmethod
    def _worktree_dict(row: dict[str, Any]) -> dict[str, Any]:
        return {
            "task_id": row["task_id"],
            "attempt": row["attempt"],
            "repository_id": row["repository_id"],
            "repository_root": row["repository_root"],
            "worktree_path": row["worktree_path"],
            "path_hash": row["path_hash"],
            "branch": row["branch_name"],
            "base_commit": row["base_commit"],
            "head_commit": row["head_commit"],
            "owner": row["owner"],
            "state": row["state"],
            "last_error": row["last_error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    async def task_create(
        self,
        task_id: str,
        plan_id: str,
        content_hash: str,
        payload: Any,
        parent_task_id: Optional[str],
    ) -> dict[str, Any]:
        if (
            not task_id
            or len(task_id) > 128
            or not plan_id
            or len(plan_id) > 128
            or (
                parent_task_id is not None
                and (not parent_task_id or len(parent_task_id) > 128)
            )
        ):
            return {
                "status": "invalid_input",
                "reason": "task_id, plan_id, and parent_task_id must be 1-128 characters when provided",
                "task_id": task_id,
            }
        if not _is_sha256(content_hash):
            return {
                "status": "invalid_input",
                "reason": "content_hash must be a 64-character lowercase SHA-256 digest; generate it with octopus_hash",
                "task_id": task_id,
            }

        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT plan_id FROM plans
                        WHERE session_id = %s AND plan_id = %s
                        FOR UPDATE
                        """,
                        (self.session_bytes, plan_id),
                    )
                    if await cur.fetchone() is None:
                        await cur.execute("ROLLBACK")
                        return {
                            "status": "invalid_reference",
                            "reference": "plan",
                            "task_id": task_id,
                        }

                    root_task_id = task_id
                    if parent_task_id is not None:
                        current_id = parent_task_id
                        visited: set[str] = set()
                        for _ in range(MAX_TASK_ANCESTRY_DEPTH):
                            if current_id in visited:
                                await cur.execute("ROLLBACK")
                                return {
                                    "status": "conflict",
                                    "reason": "invalid_parent_chain",
                                    "task_id": task_id,
                                }
                            visited.add(current_id)
                            await cur.execute(
                                """
                                SELECT task_id, plan_id, parent_task_id
                                FROM tasks
                                WHERE session_id = %s AND task_id = %s
                                FOR UPDATE
                                """,
                                (self.session_bytes, current_id),
                            )
                            ancestor = await cur.fetchone()
                            if ancestor is None:
                                await cur.execute("ROLLBACK")
                                return {
                                    "status": "invalid_reference",
                                    "reference": "parent_task",
                                    "task_id": task_id,
                                }
                            if ancestor["plan_id"] != plan_id:
                                await cur.execute("ROLLBACK")
                                return {
                                    "status": "conflict",
                                    "reason": "parent_plan_mismatch",
                                    "task_id": task_id,
                                }
                            ancestor_parent_id = ancestor["parent_task_id"]
                            if ancestor_parent_id is None:
                                root_task_id = ancestor["task_id"]
                                break
                            current_id = ancestor_parent_id
                        else:
                            await cur.execute("ROLLBACK")
                            return {
                                "status": "conflict",
                                "reason": "invalid_parent_chain",
                                "task_id": task_id,
                            }

                    await cur.execute(
                        """
                        INSERT INTO tasks
                            (session_id, task_id, plan_id, status, owner, attempts,
                             content_hash, available_at, lease_until, last_error,
                             updated_at, payload_json, parent_task_id, root_task_id)
                        VALUES (%s, %s, %s, 'pending', NULL, 0, %s,
                                UTC_TIMESTAMP(6), NULL, NULL, UTC_TIMESTAMP(6),
                                %s, %s, %s)
                        """,
                        (
                            self.session_bytes,
                            task_id,
                            plan_id,
                            content_hash,
                            _json(payload),
                            parent_task_id,
                            root_task_id,
                        ),
                    )
                    changed = cur.rowcount == 1
                    if not changed:
                        await cur.execute("ROLLBACK")
                        return {
                            "status": "conflict",
                            "reason": "task_exists",
                            "task_id": task_id,
                        }

                    await cur.execute("COMMIT")
                    return {
                        "task_id": task_id,
                        "plan_id": plan_id,
                        "status": "pending",
                        "content_hash": content_hash,
                        "root_task_id": root_task_id,
                        "session_id": self.session,
                    }
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def task_claim(
        self,
        task_id: str,
        owner: str,
        observed_status: str,
        observed_hash: str,
        new_hash: str,
    ) -> bool:
        if observed_status not in {"pending", "retry_wait", "leased"}:
            return False
        if not task_id or len(task_id) > 128 or not owner or len(owner) > 128:
            return False
        if len(observed_hash) != 64 or len(new_hash) != 64:
            return False

        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("START TRANSACTION")
                try:
                    if observed_status == "leased":
                        await cur.execute(
                            """
                            UPDATE tasks
                            SET status = 'leased', owner = %s, attempts = attempts + 1,
                                lease_until = UTC_TIMESTAMP(6) + INTERVAL 30 SECOND,
                                updated_at = UTC_TIMESTAMP(6), content_hash = %s
                            WHERE session_id = %s AND task_id = %s
                              AND status = %s AND content_hash = %s
                              AND available_at <= UTC_TIMESTAMP(6)
                              AND lease_until <= UTC_TIMESTAMP(6)
                            """,
                            (owner, new_hash, self.session_bytes, task_id,
                             observed_status, observed_hash),
                        )
                    else:
                        await cur.execute(
                            """
                            UPDATE tasks
                            SET status = 'leased', owner = %s, attempts = attempts + 1,
                                lease_until = UTC_TIMESTAMP(6) + INTERVAL 30 SECOND,
                                updated_at = UTC_TIMESTAMP(6), content_hash = %s
                            WHERE session_id = %s AND task_id = %s
                              AND status = %s AND content_hash = %s
                              AND available_at <= UTC_TIMESTAMP(6)
                              AND NOT EXISTS (
                                SELECT 1 FROM leases l
                                WHERE l.session_id = tasks.session_id
                                  AND l.task_id = tasks.task_id
                                  AND l.lease_until > UTC_TIMESTAMP(6)
                              )
                            """,
                            (owner, new_hash, self.session_bytes, task_id,
                             observed_status, observed_hash),
                        )
                    if cur.rowcount != 1:
                        await cur.execute("ROLLBACK")
                        return False

                    await cur.execute(
                        """
                        INSERT INTO leases
                            (session_id, task_id, owner, lease_until, renewed_at, content_hash)
                        VALUES (%s, %s, %s, UTC_TIMESTAMP(6) + INTERVAL 30 SECOND,
                                UTC_TIMESTAMP(6), %s)
                        ON DUPLICATE KEY UPDATE
                            owner = VALUES(owner),
                            lease_until = VALUES(lease_until),
                            renewed_at = VALUES(renewed_at),
                            content_hash = VALUES(content_hash)
                        """,
                        (self.session_bytes, task_id, owner, new_hash),
                    )
                    await cur.execute(
                        """
                        INSERT INTO audit_events
                            (session_id, actor, action, target, details_json, created_at)
                        VALUES (%s, %s, 'task_claim', %s, %s, UTC_TIMESTAMP(6))
                        """,
                        (
                            self.session_bytes,
                            owner,
                            task_id,
                            _json({"observed_status": observed_status, "new_hash": new_hash}),
                        ),
                    )
                    await cur.execute("COMMIT")
                    return True
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def task_renew(
        self,
        task_id: str,
        owner: str,
        content_hash: str,
        renewal_id: str,
    ) -> bool:
        if not task_id or len(task_id) > 128 or not owner or len(owner) > 128:
            return False
        if len(content_hash) != 64 or not renewal_id or len(renewal_id) > 128:
            return False
        if not all(c.isalnum() or c in "-_" for c in renewal_id):
            return False
        intent_id = "task_renew:" + hashlib.sha256(
            _json([self.session, task_id, renewal_id]).encode("utf-8")
        ).hexdigest()

        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    # Replay: if this renewal_id was already used, return stored outcome
                    await cur.execute(
                        """
                        SELECT result_json FROM mutation_intents
                        WHERE intent_id = %s
                        """,
                        (intent_id,),
                    )
                    row = await cur.fetchone()
                    if row is not None:
                        stored = json.loads(row["result_json"])
                        context = _json([self.session, task_id, owner, content_hash])
                        if stored.get("context") != context:
                            await cur.execute("ROLLBACK")
                            return False
                        await cur.execute("ROLLBACK")
                        return bool(stored.get("renewed"))

                    generation: Optional[int] = None
                    await cur.execute(
                        """
                        SELECT attempts FROM tasks
                        WHERE session_id = %s AND task_id = %s
                        """,
                        (self.session_bytes, task_id),
                    )
                    gen_row = await cur.fetchone()
                    if gen_row:
                        generation = gen_row["attempts"]

                    await cur.execute(
                        """
                        UPDATE tasks
                        SET lease_until = UTC_TIMESTAMP(6) + INTERVAL 30 SECOND,
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE session_id = %s AND task_id = %s
                          AND owner = %s AND status = 'leased'
                          AND content_hash = %s AND lease_until > UTC_TIMESTAMP(6)
                        """,
                        (self.session_bytes, task_id, owner, content_hash),
                    )
                    renewed = cur.rowcount == 1

                    if renewed:
                        await cur.execute(
                            """
                            UPDATE leases
                            SET lease_until = UTC_TIMESTAMP(6) + INTERVAL 30 SECOND,
                                renewed_at = UTC_TIMESTAMP(6)
                            WHERE session_id = %s AND task_id = %s
                              AND owner = %s AND content_hash = %s
                            """,
                            (self.session_bytes, task_id, owner, content_hash),
                        )

                    await cur.execute(
                        """
                        INSERT INTO mutation_intents
                            (intent_id, operation, result_json, state, created_at, updated_at)
                        VALUES (%s, 'task_renew', %s, 'pending', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                        """,
                        (
                            intent_id,
                            _json({
                                "context": _json([self.session, task_id, owner, content_hash]),
                                "generation": generation,
                                "renewed": renewed,
                                "lease_until": None,
                            }),
                        ),
                    )
                    await cur.execute("COMMIT")
                    return renewed
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def task_transition(
        self,
        task_id: str,
        owner: str,
        observed_hash: str,
        content_hash: str,
        success: bool,
        error: str,
    ) -> dict[str, Any]:
        if not task_id or len(task_id) > 128 or not owner or len(owner) > 128:
            return {"status": "conflict", "task_id": task_id}
        if len(observed_hash) != 64 or len(content_hash) != 64:
            return {"status": "conflict", "task_id": task_id}

        new_status = "succeeded" if success else "dead"

        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        UPDATE tasks
                        SET status = %s, content_hash = %s,
                            last_error = %s, updated_at = UTC_TIMESTAMP(6)
                        WHERE session_id = %s AND task_id = %s
                          AND owner = %s AND status = 'leased'
                          AND content_hash = %s
                        """,
                        (new_status, content_hash, error or None,
                         self.session_bytes, task_id, owner, observed_hash),
                    )
                    if cur.rowcount != 1:
                        await cur.execute("ROLLBACK")
                        return {"status": "conflict", "task_id": task_id}

                    await cur.execute("COMMIT")
                    return {
                        "session_id": self.session,
                        "task_id": task_id,
                        "status": new_status,
                        "content_hash": content_hash,
                    }
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def task_mark_verification_failed(
        self,
        task_id: str,
        owner: str,
        exit_code: Optional[int],
        duration_seconds: Optional[float],
        stdout: Optional[str],
        stderr: Optional[str],
    ) -> bool:
        """Mark a task as verification_failed and persist audit details."""
        details: dict[str, Any] = {
            "exit_code": exit_code,
            "duration_seconds": duration_seconds,
        }
        if stdout is not None:
            details["stdout"] = stdout[:4096]
        if stderr is not None:
            details["stderr"] = stderr[:4096]

        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        UPDATE tasks
                        SET status = 'verification_failed',
                            last_error = %s,
                            updated_at = UTC_TIMESTAMP(6)
                        WHERE session_id = %s AND task_id = %s
                          AND owner = %s AND status = 'succeeded'
                        """,
                        (
                            f"verification gate failed (exit_code={exit_code})",
                            self.session_bytes,
                            task_id,
                            owner,
                        ),
                    )
                    if cur.rowcount != 1:
                        await cur.execute("ROLLBACK")
                        return False

                    await cur.execute(
                        """
                        INSERT INTO audit_events
                            (session_id, actor, action, target, details_json, created_at)
                        VALUES (%s, %s, 'verification_failed', %s, %s, UTC_TIMESTAMP(6))
                        """,
                        (
                            self.session_bytes,
                            owner,
                            task_id,
                            _json(details),
                        ),
                    )
                    await cur.execute("COMMIT")
                    return True
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    async def task_history(self, task_id: str, limit: int) -> dict[str, Any]:
        n = max(1, min(limit, 500))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT task_id, plan_id, status, owner, attempts, content_hash,
                           parent_task_id, root_task_id, payload_json
                    FROM tasks
                    WHERE session_id = %s AND task_id = %s
                    """,
                    (self.session_bytes, task_id),
                )
                task_row = await cur.fetchone()

        events: list[dict[str, Any]] = []
        if task_row:
            payload = task_row["payload_json"]
            events.append({
                "event": "task_created",
                "task_id": task_row["task_id"],
                "plan_id": task_row["plan_id"],
                "status": task_row["status"],
                "owner": task_row["owner"],
                "attempts": task_row["attempts"],
                "content_hash": task_row["content_hash"],
                "parent_task_id": task_row["parent_task_id"],
                "root_task_id": task_row["root_task_id"],
                "payload": json.loads(payload) if payload else None,
            })

            async with db.pool.acquire() as conn2:
                async with conn2.cursor(aiomysql.DictCursor) as cur2:
                    await cur2.execute(
                        """
                        SELECT actor, action, target, details_json, created_at
                        FROM audit_events
                        WHERE session_id = %s AND target = %s
                        ORDER BY event_id ASC
                        LIMIT %s
                        """,
                        (self.session_bytes, task_id, n),
                    )
                    audit_rows = await cur2.fetchall()
            for row in audit_rows:
                details = row["details_json"]
                events.append({
                    "event": row["action"],
                    "actor": row["actor"],
                    "target": row["target"],
                    "details": json.loads(details) if details else None,
                    "created_at": row["created_at"],
                })

        events.sort(key=lambda e: str(e.get("created_at") or ""))
        events = events[:n]

        return {
            "session_id": self.session,
            "task_id": task_id,
            "events": events,
            "event_count": len(events),
        }

    # ------------------------------------------------------------------ session timeline

    async def session_timeline(
        self, limit: int, status: Optional[str]
    ) -> dict[str, Any]:
        n = max(1, min(limit, 500))
        if status:
            async with db.pool.acquire() as conn:
                async with conn.cursor(aiomysql.DictCursor) as cur:
                    await cur.execute(
                        """
                        SELECT task_id, plan_id, status, owner, attempts, content_hash,
                               parent_task_id, root_task_id, payload_json
                        FROM tasks
                        WHERE session_id = %s AND status = %s
                        ORDER BY task_id ASC
                        LIMIT %s
                        """,
                        (self.session_bytes, status, n),
                    )
                    rows = await cur.fetchall()
        else:
            async with db.pool.acquire() as conn:
                async with conn.cursor(aiomysql.DictCursor) as cur:
                    await cur.execute(
                        """
                        SELECT task_id, plan_id, status, owner, attempts, content_hash,
                               parent_task_id, root_task_id, payload_json
                        FROM tasks
                        WHERE session_id = %s
                        ORDER BY updated_at DESC, task_id ASC
                        LIMIT %s
                        """,
                        (self.session_bytes, n),
                    )
                    rows = await cur.fetchall()

        timeline = []
        for row in rows:
            payload = row["payload_json"]
            timeline.append({
                "task_id": row["task_id"],
                "plan_id": row["plan_id"],
                "status": row["status"],
                "owner": row["owner"],
                "attempts": row["attempts"],
                "content_hash": row["content_hash"],
                "parent_task_id": row["parent_task_id"],
                "root_task_id": row["root_task_id"],
                "payload": json.loads(payload) if payload else None,
            })

        return {
            "session_id": self.session,
            "tasks": timeline,
            "task_count": len(timeline),
        }

    # ------------------------------------------------------------------ status

    async def status(self) -> dict[str, Any]:
        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT CAST(UTC_TIMESTAMP(6) AS CHAR)")
                row = await cur.fetchone()
                as_of = row[0] if row else None

                await cur.execute(
                    """
                    SELECT JSON_OBJECTAGG(status, cnt)
                    FROM (
                        SELECT status, COUNT(*) AS cnt
                        FROM tasks
                        WHERE session_id = %s
                        GROUP BY status
                    ) t
                    """,
                    (self.session_bytes,),
                )
                counts_row = await cur.fetchone()
                task_counts = json.loads(counts_row[0]) if counts_row and counts_row[0] else {}

        return {
            "database_ready": True,
            "session_id": self.session,
            "freshness_as_of": as_of,
            "freshness_cursor": {},
            "freshness_lag": {},
            "freshness_source_watermarks": [],
            "task_counts": task_counts,
            "cao_session_liveness": self.session,
        }

    # ------------------------------------------------------------------ analytics log

    async def analytics_log(self, limit: int, since: Optional[str]) -> dict[str, Any]:
        n = max(1, min(limit, 500))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                if since:
                    await cur.execute(
                        """
                        SELECT r.run_id, r.state,
                               CAST(r.created_at AS CHAR) AS created_at,
                               CAST(r.updated_at AS CHAR) AS updated_at,
                               r.content_hash,
                               COUNT(s.step_id) AS step_count,
                               SUM(CASE WHEN s.state = 'failed' THEN 1 ELSE 0 END) AS failed_step_count,
                               TIMESTAMPDIFF(SECOND, r.created_at, r.updated_at) AS duration_seconds
                        FROM runs r
                        LEFT JOIN steps s ON s.run_id = r.run_id
                        WHERE r.created_at >= %s
                        GROUP BY r.run_id, r.state, r.created_at, r.updated_at, r.content_hash
                        ORDER BY r.updated_at DESC, r.run_id ASC
                        LIMIT %s
                        """,
                        (since, n),
                    )
                else:
                    await cur.execute(
                        """
                        SELECT r.run_id, r.state,
                               CAST(r.created_at AS CHAR) AS created_at,
                               CAST(r.updated_at AS CHAR) AS updated_at,
                               r.content_hash,
                               COUNT(s.step_id) AS step_count,
                               SUM(CASE WHEN s.state = 'failed' THEN 1 ELSE 0 END) AS failed_step_count,
                               TIMESTAMPDIFF(SECOND, r.created_at, r.updated_at) AS duration_seconds
                        FROM runs r
                        LEFT JOIN steps s ON s.run_id = r.run_id
                        GROUP BY r.run_id, r.state, r.created_at, r.updated_at, r.content_hash
                        ORDER BY r.updated_at DESC, r.run_id ASC
                        LIMIT %s
                        """,
                        (n,),
                    )
                rows = await cur.fetchall()

        runs = []
        for row in rows:
            runs.append({
                "run_id": row["run_id"],
                "state": row["state"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
                "content_hash": row["content_hash"],
                "step_count": row["step_count"],
                "failed_step_count": row["failed_step_count"],
                "duration_seconds": row["duration_seconds"],
            })

        return {
            "runs": runs,
            "freshness_as_of": None,
            "freshness_cursor": {},
            "freshness_lag": {},
            "freshness_source_watermarks": [],
        }

    # ------------------------------------------------------------------ analytics outcomes

    async def analytics_outcomes(self, limit: int) -> dict[str, Any]:
        n = max(1, min(limit, 500))
        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    """
                    SELECT o.outcome_id, o.run_id, o.success, o.score,
                           CAST(o.created_at AS CHAR) AS created_at,
                           o.content_hash, o.session_name, o.workflow_name,
                           o.agent_profile, o.source_terminal_id
                    FROM outcomes o
                    ORDER BY o.created_at DESC
                    LIMIT %s
                    """,
                    (n,),
                )
                rows = await cur.fetchall()

        outcomes = []
        for row in rows:
            outcomes.append({
                "outcome_id": row["outcome_id"],
                "run_id": row["run_id"],
                "success": row["success"],
                "score": row["score"],
                "created_at": row["created_at"],
                "content_hash": row["content_hash"],
                "session_name": row["session_name"],
                "workflow_name": row["workflow_name"],
                "agent_profile": row["agent_profile"],
                "source_terminal_id": row["source_terminal_id"],
            })

        return {
            "outcomes": outcomes,
            "freshness_as_of": None,
            "freshness_cursor": {},
            "freshness_lag": {},
            "freshness_source_watermarks": [],
        }

    async def analytics_ingest(self, plan_id: str) -> dict[str, Any]:
        if not plan_id or len(plan_id) > 128:
            return {"status": "invalid_input"}

        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute("START TRANSACTION")
                try:
                    await cur.execute(
                        """
                        SELECT run_id, created_at
                        FROM plans
                        WHERE session_id = %s AND plan_id = %s
                        FOR UPDATE
                        """,
                        (self.session_bytes, plan_id),
                    )
                    plan = await cur.fetchone()
                    if plan is None:
                        await cur.execute("ROLLBACK")
                        return {"status": "not_found", "plan_id": plan_id}

                    await cur.execute(
                        """
                        SELECT task_id, status, content_hash, updated_at
                        FROM tasks
                        WHERE session_id = %s AND plan_id = %s
                        ORDER BY task_id ASC
                        FOR UPDATE
                        """,
                        (self.session_bytes, plan_id),
                    )
                    tasks = await cur.fetchall()
                    if not tasks:
                        await cur.execute("ROLLBACK")
                        return {"status": "no_tasks", "plan_id": plan_id}

                    statuses = [str(task["status"]) for task in tasks]
                    if all(status == "succeeded" for status in statuses):
                        run_state = "succeeded"
                    elif any(status == "dead" for status in statuses):
                        run_state = "failed"
                    else:
                        run_state = "running"

                    run_identity = _json([plan["run_id"], plan_id]).encode()
                    run_id = _analytics_scoped_id(
                        "run", self.session_bytes, run_identity
                    )
                    snapshot = [
                        (task["task_id"], task["status"], task["content_hash"])
                        for task in tasks
                    ]
                    run_hash = hashlib.sha256(_json(snapshot).encode()).hexdigest()
                    updated_at = max(task["updated_at"] for task in tasks)

                    await cur.execute(
                        """
                        INSERT INTO runs
                            (run_id, state, created_at, updated_at, content_hash)
                        VALUES (%s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE
                            state = VALUES(state),
                            updated_at = VALUES(updated_at),
                            content_hash = VALUES(content_hash)
                        """,
                        (run_id, run_state, plan["created_at"], updated_at, run_hash),
                    )

                    outcome_count = 0
                    for task in tasks:
                        status = str(task["status"])
                        terminal = status in {"succeeded", "dead"}
                        step_state = "failed" if status == "dead" else status
                        step_outcome = (
                            "executed" if status == "succeeded"
                            else "halted" if status == "dead"
                            else None
                        )
                        step_id = _analytics_scoped_id(
                            "step", self.session_bytes, task["task_id"].encode()
                        )
                        outcome_hash = hashlib.sha256(
                            _json([status, task["content_hash"]]).encode()
                        ).hexdigest() if terminal else None

                        await cur.execute(
                            """
                            INSERT INTO steps
                                (run_id, step_id, state, outcome, step_hash,
                                 script_hash, outcome_hash, output_json, updated_at)
                            VALUES (%s, %s, %s, %s, %s, NULL, %s, NULL, %s)
                            ON DUPLICATE KEY UPDATE
                                state = VALUES(state),
                                outcome = VALUES(outcome),
                                step_hash = VALUES(step_hash),
                                outcome_hash = VALUES(outcome_hash),
                                output_json = VALUES(output_json),
                                updated_at = VALUES(updated_at)
                            """,
                            (
                                run_id,
                                step_id,
                                step_state,
                                step_outcome,
                                task["content_hash"],
                                outcome_hash,
                                task["updated_at"],
                            ),
                        )

                        if terminal:
                            outcome_id = _analytics_scoped_id(
                                "outcome",
                                self.session_bytes,
                                task["task_id"].encode(),
                            )
                            await cur.execute(
                                """
                                INSERT INTO outcomes
                                    (outcome_id, run_id, success, score, created_at,
                                     content_hash, session_name, workflow_name,
                                     agent_profile, source_terminal_id)
                                VALUES (%s, %s, %s, NULL, %s, %s, NULL, NULL, NULL, NULL)
                                ON DUPLICATE KEY UPDATE
                                    run_id = VALUES(run_id),
                                    success = VALUES(success),
                                    created_at = VALUES(created_at),
                                    content_hash = VALUES(content_hash)
                                """,
                                (
                                    outcome_id,
                                    run_id,
                                    status == "succeeded",
                                    task["updated_at"],
                                    outcome_hash,
                                ),
                            )
                            outcome_count += 1

                    await cur.execute("COMMIT")
                    return {
                        "status": "ok",
                        "plan_id": plan_id,
                        "run_id": run_id,
                        "state": run_state,
                        "step_count": len(tasks),
                        "outcome_count": outcome_count,
                    }
                except Exception:
                    await cur.execute("ROLLBACK")
                    raise

    # ------------------------------------------------------------------ analytics asof

    async def analytics_asof(
        self, table: str, selector: dict[str, str], limit: int
    ) -> dict[str, Any]:
        n = max(1, min(limit, 500))
        kind = selector.get("kind")
        name = selector.get("name")
        utc = selector.get("utc")

        if kind == "branch":
            if not name or not _valid_branch(name):
                return {"status": "error", "error": {"code": "invalid_selector"}}
            async with db.pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT hash, CAST(latest_commit_date AS CHAR)
                        FROM dolt_branches
                        WHERE CAST(name AS BINARY) = CAST(%s AS BINARY)
                        """,
                        (name,),
                    )
                    row = await cur.fetchone()
            if not row:
                return {"status": "error", "error": {"code": "snapshot_unavailable"}}
            commit, commit_time = row[0], row[1]
            if len(commit) != 32 or any(c not in "0123456789abcdef" for c in commit):
                return {"status": "error", "error": {"code": "snapshot_unavailable"}}

            columns = _analytics_columns(table)
            projection = ", ".join(f"'{c}', {c}" for c in columns)
            async with db.pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        f"SELECT JSON_OBJECT({projection}) FROM {table} AS OF '{commit}' ORDER BY 1 LIMIT %s",
                        (n,),
                    )
                    rows = await cur.fetchall()
        else:
            return {"status": "error", "error": {"code": "invalid_selector"}}

        data_rows = [json.loads(r[0]) if isinstance(r[0], str) else r[0] for r in rows]
        return {
            "table": table,
            "rows": data_rows,
            "resolved_as_of": {"commit": commit, "commit_time": commit_time},
            "freshness_as_of": None,
            "freshness_cursor": {},
            "freshness_lag": {},
            "freshness_source_watermarks": [],
        }

    # ------------------------------------------------------------------ analytics diff

    async def analytics_diff(
        self, table: str, from_ref: str, to_ref: str, limit: int
    ) -> dict[str, Any]:
        if not _valid_diff_ref(from_ref) or not _valid_diff_ref(to_ref):
            return {"status": "error", "error": {"code": "invalid_revision"}}

        n = max(1, min(limit, 500))
        async with db.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT DOLT_HASHOF(%s)", (from_ref,))
                row = await cur.fetchone()
                from_commit = row[0] if row else None
                await cur.execute("SELECT DOLT_HASHOF(%s)", (to_ref,))
                row = await cur.fetchone()
                to_commit = row[0] if row else None

        if not from_commit or not to_commit:
            return {"status": "error", "error": {"code": "invalid_revision"}}
        if len(from_commit) != 32 or len(to_commit) != 32:
            return {"status": "error", "error": {"code": "invalid_revision"}}

        columns = _analytics_columns(table)
        before = ", ".join(f"from_{c}" for c in columns)
        after = ", ".join(f"to_{c}" for c in columns)
        key = _analytics_key(table)

        async with db.pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                await cur.execute(
                    f"""
                    SELECT diff_type,
                           JSON_OBJECT({before}) AS before_obj,
                           JSON_OBJECT({after}) AS after_obj
                    FROM dolt_commit_diff_{table}
                    WHERE from_commit = %s AND to_commit = %s
                    ORDER BY COALESCE(to_{key}, from_{key}), diff_type
                    LIMIT %s
                    """,
                    (from_commit, to_commit, n + 1),
                )
                rows = await cur.fetchall()

        truncated = len(rows) > n
        rows = rows[:n]

        result_rows = []
        for row in rows:
            kind = row["diff_type"]
            before_obj = json.loads(row["before_obj"]) if isinstance(row["before_obj"], str) else row["before_obj"]
            after_obj = json.loads(row["after_obj"]) if isinstance(row["after_obj"], str) else row["after_obj"]
            before = before_obj if kind != "added" else None
            after = after_obj if kind != "removed" else None
            cells = []
            for column in columns:
                from_val = before.get(column) if before else None
                to_val = after.get(column) if after else None
                if from_val != to_val:
                    cells.append({"column": column, "from": from_val, "to": to_val})
            pk = after.get(key) if after else (before.get(key) if before else None)
            result_rows.append({
                "type": kind,
                "primary_key": pk,
                "before": before,
                "after": after,
                "cells": cells,
            })

        return {
            "table": table,
            "resolved_from": from_commit,
            "resolved_to": to_commit,
            "changed_tables": [table] if result_rows else [],
            "rows": result_rows,
            "truncated": truncated,
            "freshness_as_of": None,
            "freshness_cursor": {},
            "freshness_lag": {},
            "freshness_source_watermarks": [],
        }


# ------------------------------------------------------------------ helpers

def _valid_branch(value: str) -> bool:
    if not value or len(value) > 255:
        return False
    for part in value.split("/"):
        if not part:
            return False
        if not all(c.isalnum() or c in "_-" for c in part):
            return False
    return True


def _valid_diff_ref(value: str) -> bool:
    if not value or not value.strip():
        return False
    forbidden = set("'\"`\\")
    if any(c in forbidden or ord(c) < 32 for c in value):
        return False
    return True


def _analytics_scoped_id(kind: str, session_id: bytes, identity: bytes) -> str:
    digest = hashlib.sha256(session_id + b"\0" + identity).hexdigest()
    return f"cao-octopus-{kind}-{digest}"


def _analytics_table_meta(table: str) -> tuple[str, str, list[str]]:
    if table == "runs":
        return ("runs", "run_id", ["run_id", "state", "created_at", "updated_at", "content_hash"])
    if table == "outcomes":
        return (
            "outcomes", "outcome_id",
            ["outcome_id", "run_id", "success", "score", "created_at", "content_hash",
             "session_name", "workflow_name", "agent_profile", "source_terminal_id"],
        )
    raise ValueError(f"unknown analytics table: {table}")


def _analytics_columns(table: str) -> list[str]:
    return _analytics_table_meta(table)[2]


def _analytics_key(table: str) -> str:
    return _analytics_table_meta(table)[1]
