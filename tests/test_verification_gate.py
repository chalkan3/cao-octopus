"""Tests for the optional pre-merge verification gate in the FIFO integration path."""

import asyncio
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from git import Actor, Repo

from cao_octopus.plugin import OctopusPlugin
from cao_octopus.worktrees import (
    WorktreeInfo,
    check_merge_conflicts,
    create_initial_commit,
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


async def _run_integrate(plugin, fake, repo_path, worktree_path, target_branch, source_branch, head_commit, monkeypatch=None):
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
                clean=True,
                status="",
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
