import asyncio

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


def _install_fake_database(monkeypatch, connection):
    monkeypatch.setattr(db, "_pool", FakePool(connection))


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
