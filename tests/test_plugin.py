import asyncio
import logging
import tomllib
from pathlib import Path
import sys
import types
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
    "octopus_analytics_log",
    "octopus_analytics_outcomes",
    "octopus_analytics_ingest",
    "octopus_analytics_asof",
    "octopus_analytics_diff",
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
    assert len(list(migrations.glob("*.sql"))) == 9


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
        ("octopus_analytics_ingest", {"session_id": session_id, "plan_id": "p"}),
        ("octopus_analytics_asof", {"table": "runs", "selector": {"kind": "branch", "name": "main"}, "limit": 10}),
        ("octopus_analytics_diff", {"table": "runs", "from_ref": "main~1", "to_ref": "main", "limit": 20}),
        ("octopus_plan_get", {"id": "p", "session_id": session_id}),
        ("octopus_plan_upsert", {"session_id": session_id, "plan_id": "p", "run_id": None, "expected_version": 0,
                                 "step_ids": ["s"], "recovery_policy": {},
                                 "resolved_inputs": {}, "content_hash": "h"}),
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
