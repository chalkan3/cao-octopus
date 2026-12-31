"""GitPython-backed repository and task-worktree operations."""

import hashlib
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Iterable

from git import Actor, Repo
from git.exc import GitCommandError, InvalidGitRepositoryError, NoSuchPathError


class WorktreeError(RuntimeError):
    """A repository or task worktree operation could not be completed safely."""


@dataclass(frozen=True)
class RepositoryInfo:
    root: Path
    repository_id: str
    head_commit: str | None
    branch_name: str | None


@dataclass(frozen=True)
class WorktreeInfo:
    path: Path
    branch: str
    head_commit: str
    clean: bool
    status: str


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def normalize_repo_path(value: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 512
        or "\x00" in value
    ):
        raise WorktreeError(
            "file paths must be non-empty relative paths of at most 512 characters"
        )
    if "\\" in value or re.match(r"^[A-Za-z]:", value) is not None:
        raise WorktreeError(f"unsafe file path: {value}")
    relative = Path(value)
    if (
        relative.is_absolute()
        or not relative.parts
        or relative.as_posix() == "."
        or any(part in {"", ".", "..", ".git"} for part in relative.parts)
    ):
        raise WorktreeError(f"unsafe file path: {value}")
    return relative.as_posix()


def file_blob_hash(repository_root: str | Path, commit: str, file_path: str) -> str | None:
    path = normalize_repo_path(file_path)
    repo = Repo(Path(repository_root).resolve())
    try:
        blob = repo.commit(commit).tree / path
    except KeyError:
        return None
    if blob.type != "blob":
        raise WorktreeError(f"claim path is not a file in the base commit: {path}")
    return hashlib.sha256(blob.data_stream.read()).hexdigest()


def patch_hash(
    repository_root: str | Path,
    base_commit: str,
    head_commit: str,
    file_path: str,
) -> str:
    path = normalize_repo_path(file_path)
    repo = Repo(Path(repository_root).resolve())
    diff = repo.git.diff(base_commit, head_commit, "--", path)
    return hashlib.sha256(diff.encode("utf-8")).hexdigest()


def check_merge_conflicts(
    repository_root: str | Path, target_ref: str, source_ref: str
) -> dict[str, object]:
    repo = Repo(Path(repository_root).resolve())
    try:
        status, stdout, stderr = repo.git.execute(
            ["git", "merge-tree", "--write-tree", target_ref, source_ref],
            with_extended_output=True,
            with_exceptions=False,
        )
    except (GitCommandError, OSError) as exc:
        raise WorktreeError(f"could not inspect Git merge conflicts: {exc}") from exc

    output = "\n".join(part for part in (stdout, stderr) if part).strip()
    if status == 0:
        return {"conflicted": False, "conflict_paths": []}
    if status == 1:
        conflict_paths = sorted(
            set(
                re.findall(
                    r"CONFLICT \([^)]*\): Merge conflict in (.+)",
                    output,
                )
            )
        )
        return {"conflicted": True, "conflict_paths": conflict_paths}
    raise WorktreeError(
        f"git merge-tree failed with exit code {status}: {output[:2000]}"
    )


def integrate_worktree_branch(
    repository_root: str | Path,
    target_branch: str,
    source_branch: str,
    author_name: str,
    author_email: str,
) -> dict[str, object]:
    repo = Repo(Path(repository_root).resolve())
    if repo.bare or repo.head.is_detached:
        raise WorktreeError("integration requires a checked-out target branch")
    if repo.active_branch.name != target_branch:
        raise WorktreeError(
            f"target branch {target_branch} is not checked out in the repository"
        )
    status = repo.git.status("--porcelain", "--untracked-files=all")
    if status.strip():
        raise WorktreeError(
            "source repository has local changes; Octopus will not merge into a dirty worktree"
        )
    if not any(head.name == source_branch for head in repo.heads):
        raise WorktreeError(f"task branch does not exist: {source_branch}")
    if source_branch == target_branch:
        raise WorktreeError("task branch and target branch must be different")

    check = check_merge_conflicts(repository_root, target_branch, source_branch)
    if check["conflicted"]:
        return {
            "merged": False,
            "conflicted": True,
            "conflict_paths": check["conflict_paths"],
            "head_commit": repo.head.commit.hexsha,
        }

    try:
        with repo.git.custom_environment(
            GIT_AUTHOR_NAME=author_name,
            GIT_AUTHOR_EMAIL=author_email,
            GIT_COMMITTER_NAME=author_name,
            GIT_COMMITTER_EMAIL=author_email,
        ):
            repo.git.merge("--no-ff", "--no-edit", source_branch)
    except GitCommandError as exc:
        try:
            repo.git.merge("--abort")
        except GitCommandError as abort_exc:
            raise WorktreeError(
                f"Git could not integrate branch {source_branch}: {exc}; "
                f"merge cleanup also failed: {abort_exc}"
            ) from abort_exc
        raise WorktreeError(f"Git could not integrate branch {source_branch}: {exc}") from exc
    return {
        "merged": True,
        "conflicted": False,
        "conflict_paths": [],
        "head_commit": repo.head.commit.hexsha,
    }


def inspect_repository(directory: str | Path) -> RepositoryInfo | None:
    path = Path(directory).expanduser().resolve()
    if not path.is_dir():
        raise WorktreeError(f"working directory is not an existing directory: {path}")

    try:
        repo = Repo(path, search_parent_directories=False)
    except (InvalidGitRepositoryError, NoSuchPathError):
        return None

    if repo.bare or repo.working_tree_dir is None:
        raise WorktreeError("bare Git repositories are not supported")
    root = Path(repo.working_tree_dir).resolve()
    head = repo.head.commit.hexsha if repo.head.is_valid() else None
    branch = repo.active_branch.name if not repo.head.is_detached else None
    return RepositoryInfo(root, _digest(str(root)), head, branch)


def ensure_repository(directory: str | Path) -> RepositoryInfo:
    info = inspect_repository(directory)
    if info is not None:
        return info
    path = Path(directory).expanduser().resolve()
    Repo.init(path)
    created = inspect_repository(path)
    assert created is not None
    return created


def _validate_paths(root: Path, paths: Iterable[str]) -> list[str]:
    values = list(paths)
    result: list[str] = []
    for value in values:
        relative_path = normalize_repo_path(value)
        relative = Path(relative_path)

        candidate = root / relative
        if candidate.is_symlink() or not candidate.is_file():
            raise WorktreeError(f"not a regular file in the repository: {value}")
        resolved = candidate.resolve()
        if not resolved.is_relative_to(root):
            raise WorktreeError(f"file path escapes the repository: {value}")
        result.append(relative.as_posix())

    if len(set(result)) != len(result):
        raise WorktreeError("file paths must be unique")
    return result


def create_initial_commit(
    directory: str | Path,
    paths: Iterable[str],
    message: str,
    author_name: str,
    author_email: str,
) -> dict[str, object]:
    if not isinstance(message, str) or not message.strip():
        raise WorktreeError("commit message must not be empty")
    if not author_name or not author_email:
        raise WorktreeError("commit author identity must not be empty")

    info = ensure_repository(directory)
    repo = Repo(info.root)
    if info.head_commit is not None:
        return {
            "created": False,
            "repository_root": str(info.root),
            "head_commit": info.head_commit,
            "message": "repository already has an initial commit; no files were staged",
        }
    if repo.index.entries:
        raise WorktreeError(
            "the Git index already contains staged files; Octopus will not commit them implicitly"
        )

    relative_paths = _validate_paths(info.root, paths)
    repo.index.add(relative_paths)
    actor = Actor(author_name, author_email)
    commit = repo.index.commit(message.strip(), author=actor, committer=actor)
    return {
        "created": True,
        "repository_root": str(info.root),
        "head_commit": commit.hexsha,
        "message": commit.message.strip(),
        "paths": relative_paths,
    }


def worktree_identity(
    repository: RepositoryInfo,
    session_id: str,
    task_id: str,
    attempt: int,
) -> tuple[Path, str, str]:
    key = _digest(f"{session_id}\0{task_id}\0{attempt}")
    configured_root = os.environ.get("OCTOPUS_WORKTREE_ROOT")
    if configured_root:
        configured = Path(configured_root).expanduser().resolve()
        if configured.is_relative_to(repository.root):
            raise WorktreeError("OCTOPUS_WORKTREE_ROOT must be outside the source repository")
        parent = configured / repository.repository_id[:16]
    else:
        parent = (
            Path(tempfile.gettempdir()).resolve()
            / "cao-octopus-worktrees"
            / repository.repository_id[:16]
        )
    return parent / key[:32], f"cao-octopus/{key[:32]}", key


def create_task_worktree(
    repository_root: str | Path,
    path: str | Path,
    branch: str,
    base_commit: str,
) -> WorktreeInfo:
    repo = Repo(Path(repository_root).resolve())
    worktree_path = Path(path).expanduser().resolve()
    if not base_commit or not repo.head.is_valid():
        raise WorktreeError("repository needs an initial commit before task worktrees can be created")

    worktree_path.parent.mkdir(parents=True, exist_ok=True)
    if worktree_path.exists():
        try:
            return inspect_worktree(worktree_path)
        except WorktreeError as exc:
            raise WorktreeError(
                f"expected worktree path already exists but is not a valid task worktree: {worktree_path}"
            ) from exc

    if any(head.name == branch for head in repo.heads):
        repo.git.worktree("add", str(worktree_path), branch)
    else:
        repo.git.worktree("add", "-b", branch, str(worktree_path), base_commit)
    info = inspect_worktree(worktree_path)
    if info.branch != branch:
        raise WorktreeError("created worktree branch does not match the requested task branch")
    return info


def inspect_worktree(path: str | Path) -> WorktreeInfo:
    worktree_path = Path(path).expanduser().resolve()
    if not worktree_path.is_dir():
        raise WorktreeError(f"worktree directory does not exist: {worktree_path}")
    try:
        repo = Repo(worktree_path, search_parent_directories=False)
    except (InvalidGitRepositoryError, NoSuchPathError) as exc:
        raise WorktreeError(f"not a Git worktree: {worktree_path}") from exc
    if repo.bare or repo.working_tree_dir is None:
        raise WorktreeError(f"not a Git worktree: {worktree_path}")
    branch = repo.active_branch.name if not repo.head.is_detached else ""
    status = repo.git.status("--porcelain", "--untracked-files=all", "--ignored=matching")
    return WorktreeInfo(
        path=worktree_path,
        branch=branch,
        head_commit=repo.head.commit.hexsha if repo.head.is_valid() else "",
        clean=not status.strip(),
        status=status,
    )


def integration_blockers(status: str) -> list[str]:
    """Keep generated test artifacts from blocking an otherwise committed branch."""
    blockers: list[str] = []
    for line in status.splitlines():
        kind, path = line[:2], line[3:]
        if kind == "!!":
            continue
        if kind == "??":
            parts = PurePosixPath(path).parts
            if ("__pycache__" in parts and path.endswith(".pyc")) or ".pytest_cache" in parts:
                continue
        blockers.append(line)
    return blockers


def classify_integration_queue(
    repository_root: str | Path, claims: list[dict[str, object]]
) -> list[dict[str, object]]:
    """Identify claims that still belong to an integrable branch and task attempt."""
    repo = Repo(Path(repository_root).expanduser().resolve(), search_parent_directories=False)
    heads = {head.name: head.commit.hexsha for head in repo.heads}
    classified = []
    for claim in claims:
        reason = None
        if "task_status" in claim:
            if claim["task_status"] != "succeeded":
                reason = "task_not_succeeded"
            elif claim["task_attempts"] != claim["attempt"]:
                reason = "superseded_attempt"
            elif claim["worktree_state"] != "ready":
                reason = "worktree_not_ready"
            elif claim["worktree_branch"] != claim["branch"]:
                reason = "branch_mismatch"
            elif heads.get(str(claim["branch"])) != claim["worktree_head"]:
                reason = "branch_missing_or_changed"
        classified.append({**claim, "eligible": reason is None, "skip_reason": reason})
    return classified


def commit_worktree_paths(
    path: str | Path,
    paths: Iterable[str],
    message: str,
    author_name: str,
    author_email: str,
) -> WorktreeInfo:
    if not isinstance(message, str) or not message.strip():
        raise WorktreeError("commit message must not be empty")
    repo = Repo(Path(path).expanduser().resolve(), search_parent_directories=False)
    root = Path(repo.working_tree_dir or "").resolve()
    if not repo.head.is_valid():
        raise WorktreeError("task worktree has no initial commit")
    relative_paths = _validate_paths(root, paths)
    if not relative_paths:
        raise WorktreeError("at least one explicit relative file path is required")

    staged = {item.a_path for item in repo.index.diff("HEAD")}
    staged.update(item.a_path for item in repo.index.diff(None))
    unexpected = staged.difference(relative_paths)
    if unexpected:
        raise WorktreeError(
            "worktree has staged changes outside the requested commit paths: "
            + ", ".join(sorted(unexpected))
        )

    repo.index.add(relative_paths)
    if not repo.index.diff("HEAD"):
        raise WorktreeError("no changes to commit in the requested paths")
    actor = Actor(author_name, author_email)
    repo.index.commit(message.strip(), author=actor, committer=actor)
    return inspect_worktree(root)


def remove_clean_worktree(repository_root: str | Path, path: str | Path) -> None:
    worktree = inspect_worktree(path)
    if not worktree.clean:
        raise WorktreeError(
            "worktree contains modified, untracked, or ignored files; Octopus preserved it"
        )
    repo = Repo(Path(repository_root).resolve())
    repo.git.worktree("remove", str(worktree.path))


def create_scratch_worktree(
    repository_root: str | Path,
    path: str | Path,
    branch: str,
    base_commit: str,
) -> WorktreeInfo:
    """Create a temporary detached worktree from the combined target+candidate state.

    The worktree is created detached at ``base_commit`` (the current HEAD of the
    target branch) so verification runs against the exact tree that would result
    from integration. ``branch`` is kept for API compatibility but the scratch
    worktree does not check it out.
    """
    repo = Repo(Path(repository_root).resolve())
    worktree_path = Path(path).expanduser().resolve()
    if not base_commit or not repo.head.is_valid():
        raise WorktreeError("repository needs a valid HEAD before a scratch worktree can be created")

    worktree_path.parent.mkdir(parents=True, exist_ok=True)
    if worktree_path.exists():
        try:
            return inspect_worktree(worktree_path)
        except WorktreeError as exc:
            raise WorktreeError(
                f"scratch worktree path already exists but is not a valid task worktree: {worktree_path}"
            ) from exc

    # Create a detached worktree from the combined base state so the scratch
    # worktree never collides with a branch already checked out elsewhere.
    repo.git.worktree("add", "--detach", str(worktree_path), base_commit)
    info = inspect_worktree(worktree_path)
    return info


def remove_scratch_worktree(repository_root: str | Path, path: str | Path) -> None:
    """Remove a scratch worktree, ignoring errors so cleanup never masks results."""
    worktree_path = Path(path).expanduser().resolve()
    repo = Repo(Path(repository_root).resolve())
    try:
        repo.git.worktree("remove", "--force", str(worktree_path))
    except GitCommandError:
        pass
