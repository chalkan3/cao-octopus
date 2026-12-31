from pathlib import Path

import pytest
from git import Repo

from cao_octopus.worktrees import (
    WorktreeError,
    check_merge_conflicts,
    commit_worktree_paths,
    create_initial_commit,
    create_task_worktree,
    ensure_repository,
    file_blob_hash,
    integrate_worktree_branch,
    inspect_worktree,
    integration_blockers,
    classify_integration_queue,
    patch_hash,
    remove_clean_worktree,
    worktree_identity,
)


def _baseline(path: Path) -> str:
    path.mkdir(parents=True, exist_ok=True)
    (path / "app.py").write_text("print('base')\n", encoding="utf-8")
    result = create_initial_commit(
        path, ["app.py"], "baseline", "Octopus Test", "test@octopus.local"
    )
    return str(result["head_commit"])


def test_repository_prepare_initializes_and_commits_only_explicit_paths(tmp_path):
    (tmp_path / "app.py").write_text("print('server')\n", encoding="utf-8")
    (tmp_path / "notes.txt").write_text("leave untracked\n", encoding="utf-8")

    info = ensure_repository(tmp_path)
    assert info.head_commit is None

    result = create_initial_commit(
        tmp_path, ["app.py"], "initial server", "Octopus", "octopus@localhost"
    )

    repo = Repo(tmp_path)
    assert result["created"] is True
    assert repo.head.commit.hexsha == result["head_commit"]
    assert [item.path for item in repo.head.commit.tree.traverse() if item.type == "blob"] == [
        "app.py"
    ]
    assert "notes.txt" in repo.untracked_files


def test_repository_prepare_accepts_empty_paths_without_staging_files(tmp_path):
    (tmp_path / "app.py").write_text("print('server')\n", encoding="utf-8")

    result = create_initial_commit(
        tmp_path, [], "initialize repository", "Octopus", "octopus@localhost"
    )

    repo = Repo(tmp_path)
    assert result["created"] is True
    assert result["paths"] == []
    assert repo.head.commit.hexsha == result["head_commit"]
    assert list(repo.head.commit.tree.traverse()) == []
    assert repo.untracked_files == ["app.py"]


def test_repository_prepare_initializes_terminal_directory_not_parent_repo(tmp_path):
    parent = tmp_path / "parent"
    parent.mkdir()
    parent_repo = Repo.init(parent)
    working_directory = parent / "server"
    working_directory.mkdir()

    result = create_initial_commit(
        working_directory, [], "initialize server", "Octopus", "octopus@localhost"
    )

    assert result["repository_root"] == str(working_directory)
    assert Repo(working_directory, search_parent_directories=False).head.commit.hexsha == result["head_commit"]
    assert not parent_repo.head.is_valid()


def test_repository_prepare_does_not_make_a_second_implicit_commit(tmp_path):
    _baseline(tmp_path)
    (tmp_path / "app.py").write_text("changed\n", encoding="utf-8")

    result = create_initial_commit(
        tmp_path, ["app.py"], "another commit", "Octopus", "octopus@localhost"
    )

    assert result["created"] is False
    assert Repo(tmp_path).head.commit.message.strip() == "baseline"
    assert Repo(tmp_path).is_dirty()


@pytest.mark.parametrize(
    "path", ["../outside", ".git/config", "/tmp/outside", "C:/outside", r"..\outside"]
)
def test_repository_prepare_rejects_unsafe_paths(tmp_path, path):
    (tmp_path / "app.py").write_text("print('server')\n", encoding="utf-8")
    ensure_repository(tmp_path)

    with pytest.raises(WorktreeError, match="unsafe file path"):
        create_initial_commit(
            tmp_path, [path], "unsafe", "Octopus", "octopus@localhost"
        )


def test_task_worktree_isolated_commit_and_non_destructive_cleanup(tmp_path):
    base = _baseline(tmp_path)
    info = ensure_repository(tmp_path)
    path, branch, _ = worktree_identity(info, "a" * 32, "task", 1)

    created = create_task_worktree(tmp_path, path, branch, base)

    assert created.branch == branch
    assert created.head_commit == base
    assert created.clean
    (created.path / "app.py").write_text("print('worker')\n", encoding="utf-8")
    committed = commit_worktree_paths(
        created.path,
        ["app.py"],
        "worker change",
        "worker",
        "worker@octopus.local",
    )
    assert committed.clean
    assert committed.head_commit != base
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "print('base')\n"

    remove_clean_worktree(tmp_path, created.path)

    assert not created.path.exists()
    assert any(head.name == branch for head in Repo(tmp_path).heads)


def test_cleanup_preserves_dirty_worktree(tmp_path):
    base = _baseline(tmp_path)
    info = ensure_repository(tmp_path)
    path, branch, _ = worktree_identity(info, "b" * 32, "task", 1)
    created = create_task_worktree(tmp_path, path, branch, base)
    (created.path / "untracked.txt").write_text("preserve\n", encoding="utf-8")

    with pytest.raises(WorktreeError, match="preserved it"):
        remove_clean_worktree(tmp_path, created.path)

    assert (created.path / "untracked.txt").read_text(encoding="utf-8") == "preserve\n"
    assert inspect_worktree(created.path).clean is False


def test_integration_blockers_ignore_caches_but_preserve_source_changes():
    status = (
        "?? __pycache__/test_webserver.cpython-314.pyc\n"
        "?? .pytest_cache/v/cache/nodeids\n"
        "!! .venv/lib/site-packages/module.py\n"
        " M server.py\n"
        "?? notes.txt\n"
    )

    assert integration_blockers(status) == [" M server.py", "?? notes.txt"]


def test_integration_queue_skips_orphaned_and_failed_claims(tmp_path):
    head = _baseline(tmp_path)
    Repo(tmp_path).create_head("current-task")
    base = {
        "task_id": "current", "attempt": 1, "branch": "current-task",
        "task_status": "succeeded", "task_attempts": 1,
        "worktree_head": head, "worktree_branch": "current-task",
        "worktree_state": "ready",
    }

    queue = classify_integration_queue(tmp_path, [
        {**base, "task_id": "orphaned", "branch": "removed-task",
         "worktree_branch": "removed-task"},
        {**base, "task_id": "failed", "task_status": "verification_failed"},
        base,
    ])

    assert [item["eligible"] for item in queue] == [False, False, True]
    assert queue[0]["skip_reason"] == "branch_missing_or_changed"
    assert queue[1]["skip_reason"] == "task_not_succeeded"


def test_base_file_and_patch_hashes_are_stable_and_content_based(tmp_path):
    base = _baseline(tmp_path)
    info = ensure_repository(tmp_path)
    path, branch, _ = worktree_identity(info, "d" * 32, "hash-task", 1)
    worker = create_task_worktree(tmp_path, path, branch, base)

    base_hash = file_blob_hash(tmp_path, base, "app.py")
    assert base_hash == file_blob_hash(tmp_path, base, "app.py")
    assert file_blob_hash(tmp_path, base, "new.py") is None

    (worker.path / "app.py").write_text("print('changed')\n", encoding="utf-8")
    committed = commit_worktree_paths(
        worker.path, ["app.py"], "change", "worker", "worker@octopus.local"
    )
    digest = patch_hash(tmp_path, base, committed.head_commit, "app.py")
    assert len(digest) == 64
    assert digest != base_hash


def test_conflict_preview_and_integration_use_git_merge_tree(tmp_path):
    base = _baseline(tmp_path)
    info = ensure_repository(tmp_path)
    root = Repo(tmp_path)
    target_branch = root.active_branch.name
    first_path, first_branch, _ = worktree_identity(
        info, "e" * 32, "first-task", 1
    )
    second_path, second_branch, _ = worktree_identity(
        info, "f" * 32, "second-task", 1
    )
    first = create_task_worktree(tmp_path, first_path, first_branch, base)
    second = create_task_worktree(tmp_path, second_path, second_branch, base)
    (first.path / "app.py").write_text("print('first')\n", encoding="utf-8")
    (second.path / "app.py").write_text("print('second')\n", encoding="utf-8")
    first_commit = commit_worktree_paths(
        first.path, ["app.py"], "first", "worker", "worker@octopus.local"
    )
    commit_worktree_paths(
        second.path, ["app.py"], "second", "worker", "worker@octopus.local"
    )

    before = check_merge_conflicts(tmp_path, target_branch, first_branch)
    assert before == {"conflicted": False, "conflict_paths": []}
    merged = integrate_worktree_branch(
        tmp_path,
        target_branch,
        first_branch,
        "Octopus Integrator",
        "octopus@localhost",
    )
    assert merged["merged"] is True
    assert Repo(tmp_path).head.commit.hexsha != first_commit.head_commit

    conflict = check_merge_conflicts(tmp_path, target_branch, second_branch)
    assert conflict["conflicted"] is True
    assert "app.py" in conflict["conflict_paths"]


def test_custom_worktree_root_cannot_be_inside_source_repo(monkeypatch, tmp_path):
    info = ensure_repository(tmp_path)
    monkeypatch.setenv("OCTOPUS_WORKTREE_ROOT", str(tmp_path / "worktrees"))

    with pytest.raises(WorktreeError, match="must be outside"):
        worktree_identity(info, "c" * 32, "task", 1)
