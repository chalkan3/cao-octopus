import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from cao_octopus.db import db
from cao_octopus.repository import Repository


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rowcount = 0
        self._row = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def execute(self, query, params=None):
        normalized = " ".join(query.lower().split())
        self.connection.queries.append((normalized, params))
        self._row = None
        self.rowcount = 0

        if "from plans" in normalized:
            self._row = self.connection.plans.get((params[0], params[1]))
        elif normalized.startswith("insert ignore into plans"):
            self.rowcount = int((params[0], params[1]) not in self.connection.plans)
        elif normalized.startswith("select") and "from tasks" in normalized:
            self._row = self.connection.tasks.get((params[0], params[1]))
        elif normalized.startswith("insert into tasks"):
            self.connection.insert_params = params
            self.rowcount = 1

    async def fetchone(self):
        return self._row

    async def fetchall(self):
        return self.connection.audit_rows


class FakeConnection:
    def __init__(self, plans=(), tasks=()):
        self.plans = dict(plans)
        self.tasks = dict(tasks)
        self.queries = []
        self.insert_params = None
        self.audit_rows = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    def cursor(self, *_):
        return FakeCursor(self)


class FakePool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return self.connection


class AnalyticsCursor:
    def __init__(self, connection):
        self.connection = connection
        self._row = None
        self._rows = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def execute(self, query, params=None):
        normalized = " ".join(query.lower().split())
        self.connection.queries.append((normalized, params))
        self._row = None
        self._rows = []
        if normalized.startswith("select run_id, created_at from plans"):
            self._row = self.connection.plan
        elif normalized.startswith("select task_id, status, content_hash, updated_at from tasks"):
            self._rows = self.connection.plan_tasks
        elif normalized.startswith("insert into runs"):
            self.connection.runs.append(params)
        elif normalized.startswith("insert into steps"):
            self.connection.steps.append(params)
        elif normalized.startswith("insert into outcomes"):
            self.connection.outcomes.append(params)

    async def fetchone(self):
        return self._row

    async def fetchall(self):
        return self._rows


class AnalyticsConnection:
    def __init__(self, plan=None, plan_tasks=()):
        self.plan = plan
        self.plan_tasks = list(plan_tasks)
        self.queries = []
        self.runs = []
        self.steps = []
        self.outcomes = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    def cursor(self, *_):
        return AnalyticsCursor(self)


class CommitGuardCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rowcount = 0
        self._rows = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def execute(self, query, params=None):
        normalized = " ".join(query.lower().split())
        self.connection.queries.append((normalized, params))
        self._rows = []
        self.rowcount = 0
        if normalized.startswith("select session_id, file_path, file_path_hash"):
            hashes = set(params[1:])
            self._rows = [
                row
                for row in self.connection.leases
                if row["repository_id"] == params[0]
                and row["file_path_hash"] in hashes
                and row["state"] == "active"
                and row["active"]
            ]
        elif normalized.startswith("update file_leases"):
            self.connection.lease_updates.append(params)
            self.rowcount = 1
        elif normalized.startswith("insert into edit_claim_events"):
            self.connection.events.append(params)

    async def fetchall(self):
        return self._rows


class CommitGuardConnection:
    def __init__(self, leases=()):
        self.leases = list(leases)
        self.queries = []
        self.lease_updates = []
        self.events = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    def cursor(self, *_):
        return CommitGuardCursor(self)


def _install_fake_database(monkeypatch, connection):
    monkeypatch.setattr(db, "_pool", FakePool(connection))


def test_plan_upsert_creates_at_version_zero_with_sha256_hash(monkeypatch):
    session = bytes.fromhex("a" * 32)
    connection = FakeConnection()
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(
        Repository("a" * 32).plan_upsert(
            "plan",
            "run",
            0,
            ["step-health", "step-version"],
            {"on_step_failure": "stop"},
            {},
            "b" * 64,
        )
    )

    assert result == {
        "status": "ok",
        "session_id": "a" * 32,
        "plan_id": "plan",
        "version": 1,
        "verify_cmd": None,
        "verify_timeout_seconds": 300,
    }
    insert_query, params = next(
        item for item in connection.queries if item[0].startswith("insert ignore into plans")
    )
    assert "insert ignore into plans" in insert_query
    assert params[:3] == (session, "plan", "run")
    assert params[6] == "b" * 64  # content_hash
    assert params[7] is None  # verify_cmd
    assert params[8] == 300  # verify_timeout_seconds


def test_plan_get_selects_verification_settings_for_integration(monkeypatch):
    session_id = "a" * 32
    connection = FakeConnection(plans={
        (bytes.fromhex(session_id), "plan"): {
            "plan_id": "plan",
            "run_id": None,
            "version": 1,
            "step_ids": "[]",
            "recovery_policy": "{}",
            "resolved_inputs": "{}",
            "content_hash": "b" * 64,
            "verify_cmd": None,
            "verify_timeout_seconds": 300,
            "created_at": None,
            "updated_at": None,
        }
    }.items())
    _install_fake_database(monkeypatch, connection)

    plan = asyncio.run(Repository(session_id).plan_get("plan"))

    assert plan["verify_cmd"] is None
    assert plan["verify_timeout_seconds"] == 300
    query = connection.queries[0][0].split(" from plans")[0]
    assert "verify_cmd" in query
    assert "verify_timeout_seconds" in query


def test_task_renew_reads_dict_rows_and_replays_same_renewal(monkeypatch):
    class RenewCursor(FakeCursor):
        async def execute(self, query, params=None):
            normalized = " ".join(query.lower().split())
            self.connection.queries.append((normalized, params))
            self._row = None
            self.rowcount = 0
            if "select result_json from mutation_intents" in normalized:
                self._row = self.connection.intent_row
            elif "select attempts from tasks" in normalized:
                self._row = {"attempts": 2}
            elif normalized.startswith("update tasks set lease_until"):
                self.rowcount = 1
            elif normalized.startswith("insert into mutation_intents"):
                self.connection.intent_row = {"result_json": params[1]}

    class RenewConnection(FakeConnection):
        intent_row = None

        def cursor(self, *_):
            return RenewCursor(self)

    connection = RenewConnection()
    _install_fake_database(monkeypatch, connection)
    repository = Repository("a" * 32)
    args = ("tests", "developer-tests", "b" * 64, "tests-renew-1")

    assert asyncio.run(repository.task_renew(*args)) is True
    assert asyncio.run(repository.task_renew(*args)) is True
    assert connection.intent_row is not None


@pytest.mark.parametrize(
    ("expected_version", "content_hash", "reason"),
    [
        (-1, "a" * 64, "expected_version must be 0"),
        (0, "{}", "content_hash must be a 64-character lowercase SHA-256 digest"),
    ],
)
def test_plan_upsert_reports_invalid_input_instead_of_version_conflict(
    expected_version, content_hash, reason
):
    result = asyncio.run(
        Repository("a" * 32).plan_upsert(
            "plan", None, expected_version, [], {}, {}, content_hash
        )
    )

    assert result["status"] == "invalid_input"
    assert reason in result["reason"]


def test_task_create_reports_invalid_content_hash_before_database_access():
    result = asyncio.run(
        Repository("a" * 32).task_create(
            "task", "plan", "{}", {"instructions": "work"}, None
        )
    )

    assert result["status"] == "invalid_input"
    assert "content_hash must be a 64-character lowercase SHA-256 digest" in result["reason"]


def test_analytics_ingest_records_session_scoped_plan_snapshot(monkeypatch):
    session = bytes.fromhex("a" * 32)
    connection = AnalyticsConnection(
        plan={"run_id": "run", "created_at": "2026-12-24 10:00:00"},
        plan_tasks=[
            {
                "task_id": "completed",
                "status": "succeeded",
                "content_hash": "a" * 64,
                "updated_at": "2026-12-24 10:01:00",
            },
            {
                "task_id": "failed",
                "status": "dead",
                "content_hash": "b" * 64,
                "updated_at": "2026-12-24 10:02:00",
            },
            {
                "task_id": "pending",
                "status": "pending",
                "content_hash": "c" * 64,
                "updated_at": "2026-12-24 10:03:00",
            },
        ],
    )
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(Repository("a" * 32).analytics_ingest("plan"))

    assert result["status"] == "ok"
    assert result["plan_id"] == "plan"
    assert result["state"] == "failed"
    assert result["step_count"] == 3
    assert result["outcome_count"] == 2
    assert len(connection.runs) == 1
    assert len(connection.steps) == 3
    assert len(connection.outcomes) == 2
    assert connection.runs[0][0].startswith("cao-octopus-run-")
    assert connection.steps[0][1].startswith("cao-octopus-step-")
    assert connection.outcomes[0][0].startswith("cao-octopus-outcome-")
    assert all(
        "on duplicate key update" in query
        for query, _ in connection.queries
        if query.startswith("insert into ")
    )
    scoped_queries = [
        params
        for query, params in connection.queries
        if query.startswith("select ")
    ]
    assert scoped_queries == [(session, "plan"), (session, "plan")]

    repeated = asyncio.run(Repository("a" * 32).analytics_ingest("plan"))
    assert repeated["run_id"] == result["run_id"]
    other_session = asyncio.run(Repository("b" * 32).analytics_ingest("plan"))
    assert other_session["run_id"] != result["run_id"]


def test_analytics_ingest_does_not_write_without_plan_tasks(monkeypatch):
    _install_fake_database(
        monkeypatch,
        AnalyticsConnection(plan={"run_id": None, "created_at": "2026-12-24 10:00:00"}),
    )

    result = asyncio.run(Repository("a" * 32).analytics_ingest("plan"))

    assert result == {"status": "no_tasks", "plan_id": "plan"}


def test_analytics_ingest_marks_nonterminal_plans_as_running(monkeypatch):
    _install_fake_database(
        monkeypatch,
        AnalyticsConnection(
            plan={"run_id": None, "created_at": "2026-12-24 10:00:00"},
            plan_tasks=[
                {
                    "task_id": "pending",
                    "status": "pending",
                    "content_hash": "a" * 64,
                    "updated_at": "2026-12-24 10:01:00",
                }
            ],
        ),
    )

    result = asyncio.run(Repository("a" * 32).analytics_ingest("plan"))

    assert result["state"] == "running"
    assert result["outcome_count"] == 0


def test_task_create_checks_plan_and_derives_root_from_same_session(monkeypatch):
    session = bytes.fromhex("a" * 32)
    connection = FakeConnection(
        plans=[((session, "plan"), {"plan_id": "plan"})],
        tasks=[
            (
                (session, "root"),
                {"task_id": "root", "plan_id": "plan", "parent_task_id": None},
            ),
            (
                (session, "child"),
                {"task_id": "child", "plan_id": "plan", "parent_task_id": "root"},
            ),
        ],
    )
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(
        Repository("a" * 32).task_create(
            "leaf", "plan", "f" * 64, {"instructions": "work"}, "child"
        )
    )

    assert result["root_task_id"] == "root"
    assert connection.insert_params[0] == session
    assert connection.insert_params[-2:] == ("child", "root")
    scoped_lookups = [
        params
        for query, params in connection.queries
        if query.startswith("select") and "from tasks" in query
    ]
    assert scoped_lookups == [(session, "child"), (session, "root")]


def test_task_create_rejects_plan_from_another_session(monkeypatch):
    session = bytes.fromhex("a" * 32)
    other_session = bytes.fromhex("b" * 32)
    connection = FakeConnection(
        plans=[((other_session, "plan"), {"plan_id": "plan"})]
    )
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(
        Repository("a" * 32).task_create(
            "task", "plan", "f" * 64, {"instructions": "work"}, None
        )
    )

    assert result["status"] == "invalid_reference"
    assert result["reference"] == "plan"
    assert connection.insert_params is None
    assert connection.queries[1][1] == (session, "plan")


def test_task_create_rejects_parent_from_another_session(monkeypatch):
    session = bytes.fromhex("a" * 32)
    other_session = bytes.fromhex("b" * 32)
    connection = FakeConnection(
        plans=[((session, "plan"), {"plan_id": "plan"})],
        tasks=[
            (
                (other_session, "parent"),
                {"task_id": "parent", "plan_id": "plan", "parent_task_id": None},
            )
        ],
    )
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(
        Repository("a" * 32).task_create(
            "task", "plan", "f" * 64, {"instructions": "work"}, "parent"
        )
    )

    assert result["status"] == "invalid_reference"
    assert result["reference"] == "parent_task"
    assert connection.insert_params is None


def test_task_create_rejects_parent_from_another_plan(monkeypatch):
    session = bytes.fromhex("a" * 32)
    connection = FakeConnection(
        plans=[((session, "plan"), {"plan_id": "plan"})],
        tasks=[
            (
                (session, "parent"),
                {"task_id": "parent", "plan_id": "other-plan", "parent_task_id": None},
            )
        ],
    )
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(
        Repository("a" * 32).task_create(
            "task", "plan", "f" * 64, {"instructions": "work"}, "parent"
        )
    )

    assert result["status"] == "conflict"
    assert result["reason"] == "parent_plan_mismatch"
    assert connection.insert_params is None


def test_task_reads_only_resolve_ids_inside_the_current_session(monkeypatch):
    session = bytes.fromhex("a" * 32)
    other_session = bytes.fromhex("b" * 32)
    connection = FakeConnection(
        plans=[((other_session, "plan"), {"plan_id": "plan"})],
        tasks=[((other_session, "task"), {"task_id": "task"})],
    )
    _install_fake_database(monkeypatch, connection)
    repository = Repository("a" * 32)

    assert asyncio.run(repository.plan_get("plan")) is None
    assert asyncio.run(repository.task_get("task")) is None
    assert connection.queries[0][1] == (session, "plan")
    assert connection.queries[1][1] == (session, "task")


def test_task_history_filters_audit_events_by_session(monkeypatch):
    session = bytes.fromhex("a" * 32)
    task = {
        "task_id": "task",
        "plan_id": "plan",
        "status": "pending",
        "owner": None,
        "attempts": 0,
        "content_hash": "f" * 64,
        "parent_task_id": None,
        "root_task_id": "task",
        "payload_json": "{}",
    }
    connection = FakeConnection(
        tasks=[((session, "task"), task)]
    )
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(Repository("a" * 32).task_history("task", 10))

    assert result["event_count"] == 1
    audit_query, params = connection.queries[1]
    assert "where session_id = %s and target = %s" in audit_query
    assert params == (session, "task", 10)


def test_edit_commit_guard_requires_matching_fencing_token_and_extends_lease(monkeypatch):
    session = bytes.fromhex("a" * 32)
    path_hash = "c" * 64
    connection = CommitGuardConnection(
        leases=[
            {
                "session_id": session,
                "repository_id": "repo",
                "file_path": "app.py",
                "file_path_hash": path_hash,
                "task_id": "task",
                "attempt": 1,
                "owner": "worker",
                "lease_token": "d" * 32,
                "fencing_token": 3,
                "lease_expires_at": datetime.now(timezone.utc) + timedelta(minutes=1),
                "state": "active",
                "active": True,
            }
        ]
    )
    _install_fake_database(monkeypatch, connection)

    allowed = asyncio.run(
        Repository("a" * 32).edit_commit_guard(
            "repo",
            "task",
            1,
            "worker",
            [{"file_path": "app.py", "file_path_hash": path_hash}],
            {"app.py": "d" * 32},
            {"app.py": 3},
            set(),
        )
    )
    assert allowed == {"status": "ok"}
    assert len(connection.lease_updates) == 1
    assert len(connection.events) == 1
    assert connection.events[0][7] == "lease_extended_for_commit"

    stale = asyncio.run(
        Repository("a" * 32).edit_commit_guard(
            "repo",
            "task",
            1,
            "worker",
            [{"file_path": "app.py", "file_path_hash": path_hash}],
            {"app.py": "d" * 32},
            {"app.py": 2},
            set(),
        )
    )
    assert stale["status"] == "conflict"
    assert stale["reason"] == "file_lease_required"


def test_edit_commit_guard_requires_requested_file_lease(monkeypatch):
    connection = CommitGuardConnection()
    _install_fake_database(monkeypatch, connection)

    result = asyncio.run(
        Repository("a" * 32).edit_commit_guard(
            "repo",
            "task",
            1,
            "worker",
            [{"file_path": "app.py", "file_path_hash": "c" * 64}],
            {},
            {},
            {"app.py"},
        )
    )

    assert result == {
        "status": "conflict",
        "reason": "required_file_lease_missing",
        "file_path": "app.py",
    }
