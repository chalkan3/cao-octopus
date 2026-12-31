"""Tests for the optional pre-merge verification gate in the FIFO integration path."""

import asyncio
import shlex
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from git import Actor, Repo

from cao_octopus.plugin import OctopusPlugin
from cao_octopus.worktrees import (
    WorktreeInfo,
    check_merge_conflicts,
    commit_worktree_paths,
    create_initial_commit,
    create_task_worktree,
    ensure_repository,
    inspect_worktree,
)


class FakeRepository:
    """In-memory repository stand-in for integration-gate tests."""

    def __init__(self, session="a" * 32, default_branch="main"):
        self.session = session
        self.calls = []
        self.default_branch = default_branch
        self.task = {
            "task_id": "task-1",
            "plan_id": "plan-1",
            "status": "succeeded",
            "owner": "worker",
            "attempts": 1,
            "content_hash": "c" * 64,
        }
        self.worktree = {
            "task_id": "task-1",
            "attempt": 1,
            "repository_id": "r" * 64,
            "repository_root": "",
            "worktree_path": "",
            "path_hash": "p" * 64,
            "branch": "task-branch",
            "base_commit": "base",
            "head_commit": "base",
            "owner": "worker",
            "state": "ready",
            "last_error": None,
        }
        self.claims = [
            {
                "file_path": "app.py",
                "file_path_hash": "h" * 64,
                "scope": "*",
                "owner": "worker",
                "worktree_path": "",
                "branch_name": "task-branch",
                "base_commit": "base",
                "base_blob_sha": "b" * 64,
                "intent_summary": "edit app",
                "patch_sha": None,
                "state": "ready_to_merge",
                "ready_at": None,
                "created_at": None,
                "updated_at": None,
            }
        ]
        self.leases = []
        self.plan = None
        self.mark_failed_calls = []
        self.audit_events = []

    async def task_get(self, task_id):
        return self.task

    async def worktree_get(self, task_id, attempt):
        return self.worktree

    async def edit_claims_for_task(self, task_id, attempt):
        return self.claims

    async def edit_active_file_leases(self, repository_id, file_path_hashes):
        return []

    async def plan_get(self, plan_id):
        return self.plan

    async def task_mark_verification_failed(
        self, task_id, owner, exit_code, duration_seconds, stdout, stderr
    ):
        self.mark_failed_calls.append(
            {
                "task_id": task_id,
                "owner": owner,
                "exit_code": exit_code,
                "duration_seconds": duration_seconds,
                "stdout": stdout,
                "stderr": stderr,
            }
        )
        return True

    async def edit_claim_set_state(self, task_id, attempt, repository_id, state, actor, details=None):
        self.calls.append(("set_state", state))
        return True

    async def edit_integration_queue(self, repository_id, limit=100):
        return [
            {
                "same_session": True,
                "task_id": "task-1",
                "attempt": 1,
                "session_ref": self.session,
            }
        ]

    async def integration_lock_acquire(
        self, repository_id, task_id, attempt, owner, target_branch, lease_token, ttl_seconds=3600
    ):
        self.calls.append(("lock_acquire", target_branch))
        return {"status": "ok", "lease_token": lease_token, "fencing_token": 1}

    async def integration_lock_release(
        self, repository_id, task_id, attempt, owner, lease_token, fencing_token
    ):
        return True


def _make_repo(tmp_path):
    """Create a real Git repo with a baseline commit on the default branch."""
    repo_path = tmp_path / "repo"
    repo_path.mkdir(parents=True)
    (repo_path / "app.py").write_text("amount = 100\n", encoding="utf-8")
    info = ensure_repository(repo_path)
    assert info.head_commit is None
    create_initial_commit(repo_path, ["app.py"], "baseline", "Octopus", "octopus@localhost")
    return repo_path


def _create_branch(repo_path, branch_name, file_content):
    repo = Repo(repo_path)
    default_branch = repo.active_branch.name
    repo.git.checkout("-b", branch_name)
    (repo_path / "app.py").write_text(file_content, encoding="utf-8")
    repo.index.add(["app.py"])
    repo.index.commit(f"work on {branch_name}", author=Actor("Octopus", "octopus@localhost"))
    task_commit = repo.head.commit.hexsha
    repo.git.checkout(default_branch)
    return task_commit, default_branch


async def _run_integrate(plugin, fake, repo_path, worktree_path, target_branch, source_branch, head_commit, monkeypatch=None, status=""):
    fake.worktree["repository_root"] = str(repo_path)
    fake.worktree["worktree_path"] = str(worktree_path)
    fake.worktree["branch_name"] = source_branch
    fake.worktree["head_commit"] = head_commit
    fake.task["status"] = "succeeded"
    if monkeypatch is not None:
        monkeypatch.setattr(
            "cao_octopus.plugin.ensure_repository",
            lambda root: SimpleNamespace(
                root=Path(root), repository_id="r" * 64,
                head_commit=head_commit, branch_name=fake.default_branch,
            ),
        )
        monkeypatch.setattr(
            "cao_octopus.plugin.inspect_worktree",
            lambda path: WorktreeInfo(
                path=Path(path),
                branch=source_branch,
                head_commit=head_commit,
                clean=not status,
                status=status,
            ),
        )
        monkeypatch.setattr(
            "cao_octopus.plugin.check_merge_conflicts",
            lambda repository_root, target_ref, source_ref: {
                "conflicted": False,
                "conflict_paths": [],
            },
        )
    return await plugin._worktree_integrate(
        fake,
        {
            "task_id": "task-1",
            "owner": "worker",
            "target_branch": target_branch,
        },
    )


def test_gate_skipped_when_verify_cmd_not_configured(tmp_path, monkeypatch):
    """(a) Gate skipped when verify_cmd is not configured."""
    repo_path = _make_repo(tmp_path)
    wt_dir = tmp_path / "worktrees"
    wt_dir.mkdir()
    worktree_path = wt_dir / "task-wt"
    head_commit, default_branch = _create_branch(repo_path, "task-branch", "amount = 200\n")

    fake = FakeRepository(default_branch=default_branch)

    calls = []

    def fake_integrate(repository_root, target_branch, source_branch, author_name, author_email):
        calls.append((target_branch, source_branch))
        return {
            "merged": True,
            "conflicted": False,
            "conflict_paths": [],
            "head_commit": head_commit,
        }

    monkeypatch.setattr(
        "cao_octopus.plugin.integrate_worktree_branch",
        fake_integrate,
    )

    plugin = OctopusPlugin()
    result = asyncio.run(
        _run_integrate(
            plugin, fake, repo_path, worktree_path, default_branch, "task-branch", head_commit, monkeypatch
        )
    )

    assert result["ok"] is True
    assert calls == [(default_branch, "task-branch")]
    # No verification failed mark, no scratch worktree left behind.
    assert fake.mark_failed_calls == []


def test_integration_accepts_python_test_cache_without_removing_it(tmp_path, monkeypatch):
    repo_path = _make_repo(tmp_path)
    worktree_path = tmp_path / "worktree"
    head_commit, target_branch = _create_branch(
        repo_path, "task-branch", "amount = 200\n"
    )
    fake = FakeRepository(default_branch=target_branch)

    def fake_integrate(*_args):
        return {"merged": True, "conflicted": False, "conflict_paths": [],
                "head_commit": head_commit}

    monkeypatch.setattr("cao_octopus.plugin.integrate_worktree_branch", fake_integrate)
    result = asyncio.run(_run_integrate(
        OctopusPlugin(), fake, repo_path, worktree_path, target_branch,
        "task-branch", head_commit, monkeypatch,
        status="?? __pycache__/test_webserver.cpython-314.pyc",
    ))

    assert result["ok"] is True


def test_integration_still_rejects_uncommitted_source_change(tmp_path, monkeypatch):
    repo_path = _make_repo(tmp_path)
    head_commit, target_branch = _create_branch(
        repo_path, "task-branch", "amount = 200\n"
    )
    result = asyncio.run(_run_integrate(
        OctopusPlugin(), FakeRepository(default_branch=target_branch),
        repo_path, tmp_path / "worktree", target_branch, "task-branch",
        head_commit, monkeypatch, status=" M app.py",
    ))

    assert result["ok"] is False
    assert " M app.py" in result["error"]["message"]


def test_integration_skips_orphaned_claim_from_previous_repository(tmp_path, monkeypatch):
    repo_path = _make_repo(tmp_path)
    head_commit, target_branch = _create_branch(
        repo_path, "task-branch", "amount = 200\n"
    )
    fake = FakeRepository(default_branch=target_branch)

    async def queue(_repository_id, _limit=100):
        return [
            {"same_session": False, "task_id": "old-task", "attempt": 1,
             "session_ref": "old", "branch": "removed-branch",
             "task_status": "succeeded", "task_attempts": 1,
             "worktree_head": "a" * 40, "worktree_branch": "removed-branch",
             "worktree_state": "ready"},
            {"same_session": True, "task_id": "task-1", "attempt": 1,
             "session_ref": fake.session, "branch": "task-branch",
             "task_status": "succeeded", "task_attempts": 1,
             "worktree_head": head_commit, "worktree_branch": "task-branch",
             "worktree_state": "ready"},
        ]

    fake.edit_integration_queue = queue
    monkeypatch.setattr(
        "cao_octopus.plugin.integrate_worktree_branch",
        lambda *_args: {"merged": True, "conflicted": False,
                        "conflict_paths": [], "head_commit": head_commit},
    )

    result = asyncio.run(_run_integrate(
        OctopusPlugin(), fake, repo_path, tmp_path / "worktree",
        target_branch, "task-branch", head_commit, monkeypatch,
    ))

    assert result["ok"] is True


def test_gate_passes_and_merge_proceeds(tmp_path, monkeypatch):
    """(b) Gate passes and the real merge happens."""
    repo_path = _make_repo(tmp_path)
    wt_dir = tmp_path / "worktrees"
    wt_dir.mkdir()
    worktree_path = wt_dir / "task-wt"
    head_commit, default_branch = _create_branch(repo_path, "task-branch", "amount = 200\n")

    fake = FakeRepository(default_branch=default_branch)
    fake.plan = {"verify_cmd": "true", "verify_timeout_seconds": 60}

    merged = []

    def fake_integrate(repository_root, target_branch, source_branch, author_name, author_email):
        merged.append((target_branch, source_branch))
        return {
            "merged": True,
            "conflicted": False,
            "conflict_paths": [],
            "head_commit": head_commit,
        }

    monkeypatch.setattr(
        "cao_octopus.plugin.integrate_worktree_branch",
        fake_integrate,
    )

    plugin = OctopusPlugin()
    result = asyncio.run(
        _run_integrate(
            plugin, fake, repo_path, worktree_path, default_branch, "task-branch", head_commit, monkeypatch
        )
    )

    assert result["ok"] is True
    assert merged == [(default_branch, "task-branch")]
    assert fake.mark_failed_calls == []


def test_clean_merge_but_verify_cmd_fails_parks_task_and_cleans_scratch(
    tmp_path, monkeypatch
):
    """(c) Clean git merge where verify_cmd fails -> target untouched, scratch cleaned, task parked."""
    repo_path = _make_repo(tmp_path)
    wt_dir = tmp_path / "worktrees"
    wt_dir.mkdir()
    worktree_path = wt_dir / "task-wt"
    head_commit, default_branch = _create_branch(repo_path, "task-branch", "amount = 200\n")

    fake = FakeRepository(default_branch=default_branch)
    # verify_cmd asserts the combined contract holds; it will fail.
    fake.plan = {"verify_cmd": "echo semantic mismatch >&2; exit 1", "verify_timeout_seconds": 30}

    integrate_calls = []

    def fake_integrate(repository_root, target_branch, source_branch, author_name, author_email):
        integrate_calls.append((target_branch, source_branch))
        return {
            "merged": True,
            "conflicted": False,
            "conflict_paths": [],
            "head_commit": head_commit,
        }

    monkeypatch.setattr(
        "cao_octopus.plugin.integrate_worktree_branch",
        fake_integrate,
    )

    plugin = OctopusPlugin()
    result = asyncio.run(
        _run_integrate(
            plugin, fake, repo_path, worktree_path, default_branch, "task-branch", head_commit, monkeypatch
        )
    )

    assert result["ok"] is False
    assert result["error"]["code"] == "conflict"
    # The real merge must NOT have run.
    assert integrate_calls == []
    # Task parked as verification_failed.
    assert len(fake.mark_failed_calls) == 1
    assert fake.mark_failed_calls[0]["exit_code"] != 0
    assert fake.mark_failed_calls[0]["duration_seconds"] is None
    assert fake.mark_failed_calls[0]["stderr"] or fake.mark_failed_calls[0]["stdout"]
    # Scratch worktree cleaned up.
    scratch_root = tmp_path / "cao-octopus-scratch"
    assert not scratch_root.exists() or not list(scratch_root.rglob("*"))


def test_gate_timeout_parks_task_and_cleans_scratch(tmp_path, monkeypatch):
    """(d) Timeout handling -> task parked, scratch cleaned, target untouched."""
    repo_path = _make_repo(tmp_path)
    wt_dir = tmp_path / "worktrees"
    wt_dir.mkdir()
    worktree_path = wt_dir / "task-wt"
    head_commit, default_branch = _create_branch(repo_path, "task-branch", "amount = 200\n")

    fake = FakeRepository(default_branch=default_branch)
    fake.plan = {"verify_cmd": "sleep 10", "verify_timeout_seconds": 1}

    integrate_calls = []

    def fake_integrate(repository_root, target_branch, source_branch, author_name, author_email):
        integrate_calls.append((target_branch, source_branch))
        return {
            "merged": True,
            "conflicted": False,
            "conflict_paths": [],
            "head_commit": head_commit,
        }

    monkeypatch.setattr(
        "cao_octopus.plugin.integrate_worktree_branch",
        fake_integrate,
    )

    plugin = OctopusPlugin()
    result = asyncio.run(
        _run_integrate(
            plugin, fake, repo_path, worktree_path, default_branch, "task-branch", head_commit, monkeypatch
        )
    )

    assert result["ok"] is False
    assert result["error"]["code"] == "timeout"
    assert integrate_calls == []
    assert len(fake.mark_failed_calls) == 1
    assert fake.mark_failed_calls[0]["exit_code"] is None
    assert fake.mark_failed_calls[0]["duration_seconds"] == 1
    scratch_root = tmp_path / "cao-octopus-scratch"
    assert not scratch_root.exists() or not list(scratch_root.rglob("*"))


def test_fifo_verifies_purchase_with_api_and_receipt_changes_before_merge(tmp_path):
    """A clean merge must not publish a receipt that treats cents as euros."""
    repo_path = tmp_path / "shop"
    repo_path.mkdir()
    (repo_path / "price_api.py").write_text(
        "def order_total():\n    return 49\n", encoding="utf-8"
    )
    create_initial_commit(
        repo_path, ["price_api.py"], "shop baseline", "Octopus", "octopus@localhost"
    )
    git_repo = Repo(repo_path)
    target_branch = git_repo.active_branch.name
    base_commit = git_repo.head.commit.hexsha

    api_worktree = create_task_worktree(
        repo_path, tmp_path / "api-worktree", "api-cents", base_commit
    )
    receipt_worktree = create_task_worktree(
        repo_path, tmp_path / "receipt-worktree", "receipt", base_commit
    )
    (api_worktree.path / "price_api.py").write_text(
        "def order_total():\n    return 4900  # cents\n", encoding="utf-8"
    )
    api_commit = commit_worktree_paths(
        api_worktree.path, ["price_api.py"], "return cents", "worker", "worker@localhost"
    )
    (receipt_worktree.path / "receipt.py").write_text(
        "from price_api import order_total\n\n"
        "def purchase_receipt():\n"
        "    return f'€{order_total():,.2f}'\n",
        encoding="utf-8",
    )
    (receipt_worktree.path / "test_purchase.py").write_text(
        "import unittest\n"
        "from receipt import purchase_receipt\n\n"
        "class PurchaseTest(unittest.TestCase):\n"
        "    def test_49_euro_order(self):\n"
        "        self.assertEqual(purchase_receipt(), '€49.00')\n",
        encoding="utf-8",
    )
    receipt_commit = commit_worktree_paths(
        receipt_worktree.path,
        ["receipt.py", "test_purchase.py"],
        "create purchase receipt", "worker", "worker@localhost",
    )

    # Either branch alone merges cleanly: the failure exists only in their
    # combined behavior after the earlier API change reaches the target.
    assert check_merge_conflicts(repo_path, target_branch, "receipt")["conflicted"] is False
    assert check_merge_conflicts(repo_path, "api-cents", "receipt")["conflicted"] is False
    fake = FakeRepository(default_branch=target_branch)
    fake.worktree.update(
        repository_root=str(repo_path),
        worktree_path=str(api_worktree.path),
        branch="api-cents",
        head_commit=api_commit.head_commit,
    )
    plugin = OctopusPlugin()
    arguments = {"task_id": "task-1", "owner": "worker", "target_branch": target_branch}
    first_result = asyncio.run(plugin._worktree_integrate(fake, arguments))
    assert first_result["ok"] is True
    target_before_receipt = git_repo.head.commit.hexsha
    assert target_before_receipt != base_commit

    fake.worktree.update(
        worktree_path=str(receipt_worktree.path),
        branch="receipt",
        head_commit=receipt_commit.head_commit,
    )
    fake.claims[0]["file_path"] = "receipt.py"
    fake.plan = {
        "verify_cmd": f"{shlex.quote(sys.executable)} -m unittest discover -p test_purchase.py",
        "verify_timeout_seconds": 30,
    }

    result = asyncio.run(plugin._worktree_integrate(fake, arguments))

    assert result["ok"] is False
    assert result["error"]["code"] == "conflict"
    assert git_repo.head.commit.hexsha == target_before_receipt
    assert "receipt.py" not in git_repo.head.commit.tree
    assert len(fake.mark_failed_calls) == 1
    assert "€4,900.00" in fake.mark_failed_calls[0]["stderr"]
