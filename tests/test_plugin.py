import asyncio
import logging
import tomllib
from pathlib import Path
import sys
import types
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

try:
    import cli_agent_orchestrator.plugins  # noqa: F401
except ImportError:
    cao = types.ModuleType("cli_agent_orchestrator")
    plugins = types.ModuleType("cli_agent_orchestrator.plugins")
    plugins.CaoPlugin = type("CaoPlugin", (), {})
    cao.plugins = plugins
    sys.modules["cli_agent_orchestrator"] = cao
    sys.modules["cli_agent_orchestrator.plugins"] = plugins

from cao_octopus.plugin import OctopusPlugin


class FakeMCP:
    def __init__(self):
        self.tools = {}

    def tool(self):
        def register(function):
            self.tools[function.__name__] = function
            return function

        return register


EXPECTED_TOOLS = {
    "octopus_status",
    "octopus_workspace_start",
    "octopus_workflow_summary",
    "octopus_analytics_log",
    "octopus_analytics_outcomes",
    "octopus_analytics_ingest",
    "octopus_analytics_asof",
    "octopus_analytics_diff",
    "octopus_plan_get",
    "octopus_plan_upsert",
    "octopus_repository_prepare",
    "octopus_task_start",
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
    "octopus_task_list",
    "octopus_task_get",
    "octopus_task_create",
    "octopus_task_claim",
    "octopus_task_renew",
    "octopus_task_transition",
    "octopus_task_history",
    "octopus_session_timeline",
    "octopus_hash",
}


async def _noop_handler(repo, args):
    return {"ok": True, "data": {}}


def test_entry_point_and_tool_registration_on_each_surface():
    package_root = Path(__file__).resolve().parents[1]
    metadata = tomllib.loads((package_root / "pyproject.toml").read_text())
    assert metadata["project"]["entry-points"]["cao.plugins"]["octopus"] == (
        "cao_octopus.plugin:OctopusPlugin"
    )
    for _surface in ("cao-mcp-server", "cao-ops-mcp-server"):
        mcp = FakeMCP()
        result = OctopusPlugin().on_mcp_server(mcp)
        assert result is None
        assert set(mcp.tools) == EXPECTED_TOOLS


def test_packaged_migrations_are_available(monkeypatch):
    from cao_octopus.db import _migrations_directory

    monkeypatch.delenv("OCTOPUS_MIGRATIONS_DIR", raising=False)
    migrations = _migrations_directory()
    assert migrations == Path(__file__).resolve().parents[1] / "src/cao_octopus/migrations"
    assert len(list(migrations.glob("*.sql"))) == 13


def test_aiomysql_escapes_binary_session_parameters():
    from aiomysql.connection import escape_bytes_prefixed

    assert callable(escape_bytes_prefixed)
    assert isinstance(escape_bytes_prefixed(b"\x00" * 32), str)


def test_non_finite_timeouts_are_rejected(monkeypatch):
    plugin = OctopusPlugin()
    for value in ("NaN", "inf", "-inf"):
        monkeypatch.setenv("OCTOPUS_MCP_TIMEOUT_SECONDS", value)
        result = asyncio.run(plugin._guarded("octopus_status", _noop_handler, {}))
        assert result["error"]["code"] == "not_configured"


def test_hash_errors_are_logged(caplog):
    async def fail():
        raise TypeError("broken handler")

    with caplog.at_level(logging.ERROR, logger="cao_octopus.plugin"):
        result = asyncio.run(OctopusPlugin()._guarded("octopus_hash", fail, {}))

    assert result["error"]["code"] == "backend_error"
    assert "Octopus tool octopus_hash failed" in caplog.text
    assert "Traceback" in caplog.text


def test_identity_missing_or_invalid(monkeypatch):
    plugin = OctopusPlugin()
    monkeypatch.delenv("CAO_TERMINAL_ID", raising=False)
    result = asyncio.run(plugin._guarded("octopus_status", _noop_handler, {}))
    assert result["error"]["code"] == "identity_unavailable"

    monkeypatch.setenv("CAO_TERMINAL_ID", "not-hex")
    result = asyncio.run(plugin._guarded("octopus_status", _noop_handler, {}))
    assert result["error"]["code"] == "identity_unavailable"


def test_identity_lookup_rejects_inactive_terminal(monkeypatch):
    import requests
    from cao_octopus.session import resolve_session_incarnation

    terminal_id = "1234abcd"

    class FakeResponse:
        def __init__(self, status_code, json_data):
            self.status_code = status_code
            self._json = json_data

        def json(self):
            return self._json

        def raise_for_status(self):
            if self.status_code >= 400:
                raise requests.HTTPError(f"{self.status_code}")

    def fake_get(url, timeout):
        assert url.endswith(f"/terminals/{terminal_id}")
        return FakeResponse(200, {
            "id": terminal_id,
            "session_incarnation_id": "a" * 32,
            "status": "completed",
        })

    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.delenv("CAO_TERMINAL_ID", raising=False)

    raised = False
    try:
        asyncio.run(resolve_session_incarnation(terminal_id, 15))
    except Exception:
        raised = True
    assert raised

    monkeypatch.setenv("CAO_TERMINAL_ID", terminal_id)


def test_child_terminals_inherit_caller_session_without_crossing_roots(monkeypatch):
    import requests
    from cao_octopus.session import resolve_session_incarnation

    records = {
        "11111111": {
            "id": "11111111",
            "session_incarnation_id": "b" * 32,
            "status": "processing",
            "caller_id": "22222222",
        },
        "22222222": {
            "id": "22222222",
            "session_incarnation_id": "a" * 32,
            "status": "completed",
            "caller_id": None,
        },
        "33333333": {
            "id": "33333333",
            "session_incarnation_id": "c" * 32,
            "status": "idle",
            "caller_id": None,
        },
    }

    class FakeResponse:
        status_code = 200

        def __init__(self, terminal):
            self.terminal = terminal

        def json(self):
            return self.terminal

        def raise_for_status(self):
            pass

    def fake_get(url, timeout):
        terminal_id = url.rsplit("/", 1)[-1]
        return FakeResponse(records[terminal_id])

    monkeypatch.setattr(requests, "get", fake_get)

    assert asyncio.run(resolve_session_incarnation("11111111", 15)) == "a" * 32
    assert asyncio.run(resolve_session_incarnation("33333333", 15)) == "c" * 32


def test_caller_chain_cycles_fail_closed(monkeypatch):
    import requests
    from cao_octopus.session import resolve_session_incarnation

    records = {
        "11111111": {
            "id": "11111111",
            "session_incarnation_id": "a" * 32,
            "status": "processing",
            "caller_id": "22222222",
        },
        "22222222": {
            "id": "22222222",
            "session_incarnation_id": "b" * 32,
            "caller_id": "11111111",
        },
    }

    class FakeResponse:
        status_code = 200

        def __init__(self, terminal):
            self.terminal = terminal

        def json(self):
            return self.terminal

        def raise_for_status(self):
            pass

    monkeypatch.setattr(
        requests,
        "get",
        lambda url, timeout: FakeResponse(records[url.rsplit("/", 1)[-1]]),
    )

    with pytest.raises(ValueError, match="caller chain contains a cycle"):
        asyncio.run(resolve_session_incarnation("11111111", 15))


def test_lifecycle_wrappers_route_to_guarded():
    plugin = OctopusPlugin()
    seen = []

    async def capture(name, handler, args):
        seen.append((name, args))
        return {"ok": True, "data": {}}

    plugin._guarded = capture
    mcp = FakeMCP()
    plugin.on_mcp_server(mcp)

    session_id = "a" * 32
    calls = [
        ("octopus_repository_prepare", {"session_id": session_id, "paths": ["app.py"], "message": "baseline"}),
        ("octopus_task_start", {"session_id": session_id, "task_id": "t", "owner": "worker"}),
        ("octopus_worktree_create", {"session_id": session_id, "task_id": "t", "owner": "worker"}),
        ("octopus_worktree_commit", {"session_id": session_id, "task_id": "t", "owner": "worker",
                                     "paths": ["app.py"], "message": "add route",
                                     "lease_tokens": {}, "fencing_tokens": {}}),
        ("octopus_edit_conflicts", {"session_id": session_id, "task_id": "t", "attempt": 1}),
        ("octopus_edit_history", {"session_id": session_id, "task_id": "t",
                                  "attempt": 1, "limit": 20}),
        ("octopus_edit_claim_release", {"session_id": session_id, "task_id": "t",
                                        "owner": "worker", "file_path": "app.py",
                                        "reason": ""}),
        ("octopus_edit_lease_acquire", {"session_id": session_id, "task_id": "t",
                                        "owner": "worker", "file_path": "app.py",
                                        "ttl_seconds": 60, "intent_summary": "edit"}),
        ("octopus_edit_lease_renew", {"session_id": session_id, "task_id": "t",
                                      "owner": "worker", "file_path": "app.py",
                                      "lease_token": "token", "fencing_token": 1,
                                      "ttl_seconds": 60}),
        ("octopus_edit_lease_release", {"session_id": session_id, "task_id": "t",
                                        "owner": "worker", "file_path": "app.py",
                                        "lease_token": "token", "fencing_token": 1}),
        ("octopus_worktree_conflict_check", {"session_id": session_id, "task_id": "t",
                                             "attempt": 1, "target_branch": "main"}),
        ("octopus_worktree_integration_queue", {"session_id": session_id, "task_id": "t",
                                                "attempt": 1, "limit": 20}),
        ("octopus_worktree_integrate", {"session_id": session_id, "task_id": "t",
                                        "owner": "supervisor", "target_branch": "main"}),
        ("octopus_dolt_checkpoint", {"session_id": session_id, "plan_id": "p",
                                     "message": "checkpoint"}),
        ("octopus_worktree_status", {"session_id": session_id, "task_id": "t", "attempt": 1}),
        ("octopus_worktree_list", {"session_id": session_id, "task_id": "t", "limit": 5}),
        ("octopus_worktree_cleanup", {"session_id": session_id, "task_id": "t", "attempt": 1}),
        ("octopus_analytics_ingest", {"session_id": session_id, "plan_id": "p"}),
        ("octopus_analytics_asof", {"table": "runs", "selector": {"kind": "branch", "name": "main"}, "limit": 10}),
        ("octopus_analytics_diff", {"table": "runs", "from_ref": "main~1", "to_ref": "main", "limit": 20}),
        ("octopus_plan_get", {"id": "p", "session_id": session_id}),
        ("octopus_plan_upsert", {"session_id": session_id, "plan_id": "p", "run_id": None, "expected_version": 0,
                                 "step_ids": ["s"], "recovery_policy": {},
                                 "resolved_inputs": {}, "content_hash": "h",
                                 "verify_cmd": "python3 check.py",
                                 "verify_timeout_seconds": 120}),
        ("octopus_task_list", {"session_id": session_id, "limit": 5}),
        ("octopus_task_get", {"id": "t", "session_id": session_id}),
        ("octopus_task_create", {"session_id": session_id, "task_id": "t", "plan_id": "p", "content_hash": "h",
                                 "payload": {"instructions": "work"}, "parent_task_id": "root"}),
        ("octopus_task_claim", {"session_id": session_id, "task_id": "t", "owner": "o", "observed_status": "pending",
                                "observed_hash": "a", "new_hash": "b"}),
        ("octopus_task_renew", {"session_id": session_id, "task_id": "t", "owner": "o", "content_hash": "h", "renewal_id": "r"}),
        ("octopus_task_transition", {"session_id": session_id, "task_id": "t", "owner": "o", "observed_hash": "a",
                                     "content_hash": "b", "success": True, "error": ""}),
        ("octopus_task_history", {"session_id": session_id, "task_id": "t", "limit": 50}),
        ("octopus_session_timeline", {"session_id": session_id, "limit": 50, "status": "pending"}),
    ]
    for name, arguments in calls:
        asyncio.run(mcp.tools[name](**arguments))

    assert seen == [(name, args) for name, args in calls]


def test_plan_upsert_exposes_hash_validation_error():
    class InvalidPlanRepository:
        async def plan_upsert(self, *_args):
            return {
                "status": "invalid_input",
                "reason": "content_hash must be a 64-character lowercase SHA-256 digest; generate it with octopus_hash",
            }

    result = asyncio.run(
        OctopusPlugin()._plan_upsert(
            InvalidPlanRepository(),
            {
                "plan_id": "plan",
                "run_id": None,
                "expected_version": 0,
                "step_ids": [],
                "recovery_policy": {},
                "resolved_inputs": {},
                "content_hash": "{}",
            },
        )
    )

    assert result["error"]["code"] == "invalid_input"
    assert "generate it with octopus_hash" in result["error"]["message"]


def test_task_create_reports_missing_plan_as_not_found():
    class MissingPlanRepository:
        async def task_create(self, *_args):
            return {"status": "invalid_reference", "reference": "plan"}

    result = asyncio.run(
        OctopusPlugin()._task_create(
            MissingPlanRepository(),
            {
                "task_id": "task-health",
                "plan_id": "plan",
                "content_hash": "a" * 64,
                "payload": {},
            },
        )
    )

    assert result["error"]["code"] == "not_found"
    assert result["error"]["message"] == "plan not found in the current plan session"


def test_workspace_start_prepares_terminal_directory_and_reports_next_action(tmp_path):
    plugin = OctopusPlugin()

    async def working_directory(_repo):
        return str(tmp_path), None

    plugin._terminal_working_directory = working_directory
    session = SimpleNamespace(session="a" * 32)
    preview = asyncio.run(plugin._workspace_start(session, {
        "prepare": False, "paths": [], "message": "baseline",
    }))
    assert preview["data"]["next_action"] == "prepare_repository"
    assert not (tmp_path / ".git").exists()
    first = asyncio.run(plugin._workspace_start(session, {
        "prepare": True, "paths": [], "message": "baseline",
    }))
    second = asyncio.run(plugin._workspace_start(session, {
        "prepare": True, "paths": [], "message": "baseline",
    }))

    assert first["ok"] is True
    assert first["data"]["session_id"] == session.session
    assert first["data"]["repository_root"] == str(tmp_path)
    assert first["data"]["next_action"] == "create_plan"
    assert first["data"]["prepared"]["created"] is True
    assert second["data"]["prepared"]["created"] is False


def test_plan_and_task_hashes_are_computed_when_omitted():
    from cao_octopus.plugin import _content_digest

    class CaptureRepository:
        def __init__(self):
            self.plan_args = None
            self.task_args = None

        async def plan_upsert(self, *args):
            self.plan_args = args
            return {"status": "created", "content_hash": args[6]}

        async def task_create(self, *args):
            self.task_args = args
            return {"status": "created", "content_hash": args[2]}

    repo = CaptureRepository()
    plugin = OctopusPlugin()
    plan = {
        "plan_id": "plan", "run_id": None, "expected_version": 0,
        "step_ids": ["step"], "recovery_policy": {}, "resolved_inputs": {"x": 1},
    }
    task = {"task_id": "task", "plan_id": "plan", "payload": {"instructions": "work"}}

    plan_result = asyncio.run(plugin._plan_upsert(repo, plan))
    task_result = asyncio.run(plugin._task_create(repo, task))

    assert plan_result["ok"] and task_result["ok"]
    assert repo.plan_args[6] == _content_digest({
        "plan_id": "plan", "run_id": None, "step_ids": ["step"],
        "recovery_policy": {}, "resolved_inputs": {"x": 1},
        "verify_cmd": None, "verify_timeout_seconds": None,
    })
    assert repo.task_args[2] == _content_digest(task["payload"])


def test_workflow_summary_reports_queue_and_verification_failure(tmp_path):
    from cao_octopus.worktrees import ensure_repository

    ensure_repository(tmp_path)
    plugin = OctopusPlugin()

    async def working_directory(_repo):
        return str(tmp_path), None

    plugin._terminal_working_directory = working_directory

    class SummaryRepository:
        session = "a" * 32

        async def workflow_tasks(self, plan_id, limit):
            assert (plan_id, limit) == ("plan", 10)
            return {"counts": {"verification_failed": 1}, "tasks": [
                {"task_id": "task", "status": "verification_failed", "last_error": "test failed"}
            ], "has_more": False}

        async def workflow_worktrees(self, plan_id, repository_id, limit):
            return {"worktrees": [{"task_id": "task", "state": "ready"}], "has_more": False}

        async def edit_integration_queue(self, repository_id, limit):
            return [{"task_id": "task", "state": "conflicted"}]

        async def workflow_verification_failures(self, plan_id, limit):
            return {"events": [{"task_id": "task", "details": {"stderr": "test failed"}}],
                    "has_more": False}

        async def plan_get(self, plan_id):
            return {"plan_id": plan_id}

    result = asyncio.run(plugin._workflow_summary(
        SummaryRepository(), {"plan_id": "plan", "limit": 10}
    ))

    assert result["ok"] is True
    assert result["data"]["repository_root"] == str(tmp_path)
    assert result["data"]["task_counts"] == {"verification_failed": 1}
    assert result["data"]["verification_failures"][0]["details"]["stderr"] == "test failed"
    assert result["data"]["conflicts"][0]["state"] == "conflicted"


def test_task_start_claims_once_and_recovers_the_same_worktree(monkeypatch, tmp_path):
    from cao_octopus.worktrees import create_initial_commit

    repo_root = tmp_path / "repo"
    repo_root.mkdir()
    (repo_root / "app.py").write_text("print('base')\n", encoding="utf-8")
    create_initial_commit(
        repo_root, ["app.py"], "baseline", "Octopus", "octopus@localhost"
    )
    monkeypatch.setenv("CAO_TERMINAL_ID", "1234abcd")
    monkeypatch.setenv("OCTOPUS_WORKTREE_ROOT", str(tmp_path / "worktrees"))

    async def session_id(*_args):
        return "a" * 32

    async def working_directory(*_args):
        return str(repo_root)

    monkeypatch.setattr("cao_octopus.plugin.resolve_session_incarnation", session_id)
    monkeypatch.setattr(
        "cao_octopus.plugin.resolve_terminal_working_directory", working_directory
    )

    class FakeTaskRepository:
        session = "a" * 32

        def __init__(self):
            self.task = {
                "task_id": "task",
                "plan_id": "plan",
                "status": "pending",
                "owner": None,
                "attempts": 0,
                "content_hash": "b" * 64,
                "payload": {
                    "instructions": "edit app.py",
                    "edit_intents": [
                        {
                            "file_path": "app.py",
                            "scope": "route:health",
                            "intent_summary": "Add health route",
                        }
                    ],
                },
                "lease_until": None,
            }
            self.worktree = None
            self.claim_calls = 0
            self.edit_claims = []

        async def task_get(self, _task_id):
            return dict(self.task)

        async def task_claim(self, task_id, owner, _status, _old_hash, _new_hash):
            self.claim_calls += 1
            self.task.update(
                {
                    "status": "leased",
                    "owner": owner,
                    "attempts": 1,
                    "lease_until": datetime.now(timezone.utc) + timedelta(minutes=1),
                }
            )
            return True

        async def worktree_get(self, _task_id, _attempt):
            return dict(self.worktree) if self.worktree else None

        async def worktree_reserve(self, *args):
            (
                task_id,
                attempt,
                repository_id,
                repository_root,
                worktree_path,
                path_hash,
                branch,
                base_commit,
                owner,
            ) = args
            self.worktree = {
                "task_id": task_id,
                "attempt": attempt,
                "repository_id": repository_id,
                "repository_root": repository_root,
                "worktree_path": worktree_path,
                "path_hash": path_hash,
                "branch": branch,
                "base_commit": base_commit,
                "owner": owner,
                "state": "preparing",
            }
            return {"status": "ok"}

        async def worktree_mark_ready(self, _task_id, _attempt, head_commit):
            self.worktree["state"] = "ready"
            self.worktree["head_commit"] = head_commit
            return True

        async def worktree_mark_error(self, _task_id, _attempt, _message):
            self.worktree["state"] = "error"

        async def edit_claim_register_many(self, claims):
            self.edit_claims.extend(claims)
            return {"status": "ok", "claims": claims}

        async def edit_claim_conflicts(self, _task_id, _attempt, _repository_id):
            return []

    repository = FakeTaskRepository()
    plugin = OctopusPlugin()
    arguments = {"task_id": "task", "owner": "worker"}

    first = asyncio.run(plugin._task_start(repository, arguments))
    second = asyncio.run(plugin._task_start(repository, arguments))

    assert first["ok"] is True
    assert second["ok"] is True
    assert first["data"]["worktree"]["worktree_path"] == second["data"]["worktree"]["worktree_path"]
    assert first["data"]["edit_claims"][0]["file_path"] == "app.py"
    assert first["data"]["edit_claims"][0]["scope"] == "route:health"
    assert len(first["data"]["edit_claims"][0]["base_blob_sha"]) == 64
    assert first["data"]["edit_overlaps"] == []
    assert repository.claim_calls == 1


def test_task_start_initializes_git_but_does_not_claim_without_baseline_commit(
    monkeypatch, tmp_path
):
    repo_root = tmp_path / "empty-git"
    repo_root.mkdir()
    (repo_root / "app.py").write_text("print('base')\n", encoding="utf-8")
    monkeypatch.setenv("CAO_TERMINAL_ID", "1234abcd")

    async def session_id(*_args):
        return "a" * 32

    async def working_directory(*_args):
        return str(repo_root)

    monkeypatch.setattr("cao_octopus.plugin.resolve_session_incarnation", session_id)
    monkeypatch.setattr(
        "cao_octopus.plugin.resolve_terminal_working_directory", working_directory
    )

    class PendingTaskRepository:
        session = "a" * 32

        def __init__(self):
            self.claim_calls = 0

        async def task_get(self, _task_id):
            return {
                "task_id": "task",
                "plan_id": "plan",
                "status": "pending",
                "owner": None,
                "attempts": 0,
                "content_hash": "b" * 64,
                "payload": {},
                "lease_until": None,
            }

        async def task_claim(self, *_args):
            self.claim_calls += 1
            return True

    repository = PendingTaskRepository()
    result = asyncio.run(
        OctopusPlugin()._task_start(
            repository, {"task_id": "task", "owner": "worker"}
        )
    )

    assert result["ok"] is False
    assert "octopus_repository_prepare" in result["error"]["message"]
    assert repository.claim_calls == 0
    assert (repo_root / ".git").is_dir()


def test_task_success_requires_committed_claims_and_released_owned_leases():
    class TransitionRepository:
        session = "a" * 32

        def __init__(self, claim_state, leases):
            self.claim_state = claim_state
            self.leases = leases
            self.transition_calls = 0

        async def task_get(self, _task_id):
            return {
                "task_id": "task",
                "status": "leased",
                "owner": "worker",
                "attempts": 1,
                "lease_until": datetime.now(timezone.utc) + timedelta(minutes=1),
            }

        async def worktree_get(self, _task_id, _attempt):
            return {"repository_id": "repo"}

        async def edit_claims_for_task(self, _task_id, _attempt):
            return [
                {
                    "file_path": "app.py",
                    "file_path_hash": "c" * 64,
                    "state": self.claim_state,
                }
            ]

        async def edit_active_file_leases(self, _repository_id, _path_hashes):
            return self.leases

        async def task_transition(self, *_args):
            self.transition_calls += 1
            return {"status": "succeeded", "task_id": "task"}

    arguments = {
        "task_id": "task",
        "owner": "worker",
        "observed_hash": "b" * 64,
        "content_hash": "d" * 64,
        "success": True,
        "error": "",
    }
    pending = TransitionRepository("in_progress", [])
    result = asyncio.run(OctopusPlugin()._task_transition(pending, arguments))
    assert result["error"]["code"] == "conflict"
    assert pending.transition_calls == 0

    own_lease = TransitionRepository(
        "ready_to_merge",
        [
            {
                "session_id": "a" * 32,
                "task_id": "task",
                "attempt": 1,
                "owner": "worker",
                "file_path": "app.py",
            }
        ],
    )
    result = asyncio.run(OctopusPlugin()._task_transition(own_lease, arguments))
    assert result["error"]["code"] == "conflict"
    assert own_lease.transition_calls == 0

    other_lease = TransitionRepository(
        "ready_to_merge",
        [
            {
                "session_id": "a" * 32,
                "task_id": "other-task",
                "attempt": 1,
                "owner": "other-worker",
                "file_path": "app.py",
            }
        ],
    )
    result = asyncio.run(OctopusPlugin()._task_transition(other_lease, arguments))
    assert result["ok"] is True
    assert other_lease.transition_calls == 1


def test_cleanup_cannot_remove_worktree_before_claim_integration():
    class CleanupRepository:
        async def task_get(self, _task_id):
            return {"task_id": "task", "status": "succeeded", "attempts": 1}

        async def edit_claims_for_task(self, _task_id, _attempt):
            return [{"file_path": "app.py", "state": "ready_to_merge"}]

    result = asyncio.run(
        OctopusPlugin()._worktree_cleanup(
            CleanupRepository(), {"task_id": "task", "attempt": 1}
        )
    )

    assert result["error"]["code"] == "conflict"
    assert "integrate or release" in result["error"]["message"]


def test_scoped_tools_require_and_use_explicit_session_capability(monkeypatch):
    from cao_octopus.db import db

    plugin = OctopusPlugin()
    # A delegated session capability remains usable after its CAO terminal ends.
    monkeypatch.setenv("CAO_TERMINAL_ID", "1234abcd")

    def fail_if_resolved(*_args):
        pytest.fail("explicit session capabilities must not resolve terminal identity")

    monkeypatch.setattr(
        "cao_octopus.plugin.resolve_session_incarnation",
        fail_if_resolved,
    )
    monkeypatch.setattr(db, "connect", _noop_async)
    monkeypatch.setattr(db, "disconnect", _noop_async)
    selected = []

    async def capture(repo, _arguments):
        selected.append(repo.session)
        return {"ok": True}

    result = asyncio.run(
        plugin._guarded(
            "octopus_task_get",
            capture,
            {"id": "task", "session_id": "b" * 32},
        )
    )

    assert result == {"ok": True}
    assert selected == ["b" * 32]


@pytest.mark.parametrize("session_id", [None, "placeholder", "a" * 31])
def test_scoped_tools_reject_invalid_session_capability(session_id):
    arguments = {"id": "task"}
    if session_id is not None:
        arguments["session_id"] = session_id

    result = asyncio.run(
        OctopusPlugin()._guarded("octopus_task_get", _noop_handler, arguments)
    )

    assert result["error"]["code"] == "invalid_input"


def test_analytics_ingest_requires_explicit_session_capability():
    result = asyncio.run(
        OctopusPlugin()._guarded(
            "octopus_analytics_ingest",
            _noop_handler,
            {"plan_id": "plan"},
        )
    )

    assert result["error"]["code"] == "invalid_input"


async def _resolved_session(session_id):
    return session_id


async def _noop_async():
    return None


def test_analytics_log_omits_unset_since(monkeypatch):
    plugin = OctopusPlugin()
    forwarded = []

    async def capture(name, handler, args):
        forwarded.append((name, args))
        return {"ok": True, "data": {}}

    monkeypatch.setattr(plugin, "_guarded", capture)
    mcp = FakeMCP()
    plugin.on_mcp_server(mcp)
    asyncio.run(mcp.tools["octopus_analytics_log"]())
    asyncio.run(mcp.tools["octopus_analytics_log"](limit=7, since="2026-01-01T00:00:00Z"))
    assert forwarded == [
        ("octopus_analytics_log", {"limit": 100}),
        ("octopus_analytics_log", {"limit": 7, "since": "2026-01-01T00:00:00Z"}),
    ]


def test_octopus_hash_produces_digest():
    mcp = FakeMCP()
    OctopusPlugin().on_mcp_server(mcp)
    result = asyncio.run(mcp.tools["octopus_hash"]({"key": "value"}))
    assert result["ok"] is True
    assert len(result["data"]["content_hash"]) == 64


def test_error_envelope_structure():
    from cao_octopus.errors import error, success
    assert error("not_found", "missing") == {"ok": False, "error": {"code": "not_found", "message": "missing"}}
    assert success({"a": 1}) == {"ok": True, "data": {"a": 1}}
    assert success() == {"ok": True, "data": None}
