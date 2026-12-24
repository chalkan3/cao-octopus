"""Data access layer for Octopus domain entities.

All operations are scoped to a single CAO session, identified by the
``session_id`` (a 32-byte value derived from the terminal's
``session_incarnation_id``). Mutations use compare-and-set / compare-and-swap
guards so concurrent workers cannot corrupt state.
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
                           resolved_inputs, content_hash, created_at, updated_at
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
    ) -> dict[str, Any]:
        if not plan_id or len(plan_id) > 128 or len(content_hash) != 64:
            return {"status": "conflict", "plan_id": plan_id, "expected_version": expected_version}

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
                                 created_at, updated_at)
                            VALUES (%s, %s, %s, 1, %s, %s, %s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                            """,
                            (
                                self.session_bytes,
                                plan_id,
                                run_id,
                                _json(step_ids),
                                _json(recovery_policy),
                                _json(resolved_inputs),
                                content_hash,
                            ),
                        )
                        changed = cur.rowcount == 1
                    else:
                        await cur.execute(
                            """
                            UPDATE plans
                            SET run_id = %s, step_ids = %s, recovery_policy = %s,
                                resolved_inputs = %s, content_hash = %s,
                                version = version + 1, updated_at = UTC_TIMESTAMP(6)
                            WHERE session_id = %s AND plan_id = %s AND version = %s
                            """,
                            (
                                run_id,
                                _json(step_ids),
                                _json(recovery_policy),
                                _json(resolved_inputs),
                                content_hash,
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
            or len(content_hash) != 64
            or (
                parent_task_id is not None
                and (not parent_task_id or len(parent_task_id) > 128)
            )
        ):
            return {"status": "conflict", "reason": "invalid_input", "task_id": task_id}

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
                        stored = json.loads(row[0])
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
                        generation = gen_row[0]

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
