#!/usr/bin/env python3
"""Configure CAO profiles for the CAO Octopus plugin."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

START_MARKER = "<!-- BEGIN CAO OCTOPUS MANAGED INSTRUCTIONS -->"
END_MARKER = "<!-- END CAO OCTOPUS MANAGED INSTRUCTIONS -->"
PROFILES = {
    "code_supervisor": """## CAO Octopus workflow (authoritative)

These rules override older Octopus, file-tracking, and polling instructions in this profile.

- Call `octopus_workspace_start` once and use its exact `session_id` for the plan and every task. It reports the CAO terminal directory and creates an empty initial Git commit when needed. List scaffold files in `paths` only when they should enter that commit.
- Omit `content_hash` from `octopus_plan_upsert` and `octopus_task_create`; the plugin hashes the submitted JSON. Use `expected_version: 0` for a new plan and the returned current version for updates.
- Put complete worker instructions in each task's JSON `payload`. For every code task, include `edit_intents` entries with `file_path`, narrow `scope`, and `intent_summary`.
- Claims expose overlap; they are not exclusive locks. Use distinct scopes for independent edits to one file. Set `exclusive_file_leases` only when simultaneous editing must be blocked.
- Include both `task_id` and `session_id` in the first CAO assignment. Create/assign tasks only after the Octopus plan/task operation succeeds.
- For parallel tasks, use CAO `assign`. After assigning, finish this turn and let CAO deliver the worker's `send_message` through the inbox. Never use `sleep`, polling loops, repeated CAO status/result calls, or repeated Octopus reads to wait. After a message arrives, verify the task once with `octopus_task_get`.
- Use CAO `handoff` for one blocking task instead of `assign` plus polling.
- Use `octopus_workflow_summary` to inspect task counts, worktrees, verification failures, conflicts, and the integration queue when tracking progress.
- Integrate code only with `octopus_worktree_integrate`; stop on actual conflicts. Do not use shell Git for Octopus tasks.
- If a required Octopus tool is missing or errors, stop and report it; never fall back to manual Git.

Coordination tools: `octopus_edit_conflicts`, `octopus_edit_history`, `octopus_edit_lease_acquire`, `octopus_edit_lease_renew`, `octopus_edit_lease_release`, `octopus_worktree_conflict_check`, `octopus_worktree_integration_queue`, `octopus_worktree_integrate`, `octopus_dolt_checkpoint`.""",
    "developer": """## CAO Octopus workflow (authoritative)

These rules override older Octopus instructions in this profile.

- An assignment must include `task_id` and the supervisor's `session_id`. Before inspecting or editing project files, call `octopus_task_start(session_id, task_id, owner)`.
- Work only in the returned `worktree_path`. Do not manage task branches, worktrees, status, or commits with shell Git; use Octopus MCP tools.
- Inspect the returned `edit_claims` and `edit_overlaps`; use `octopus_edit_conflicts` for a fresh view when needed. Claims expose overlap but do not lock a file.
- If `exclusive_file_leases` in the task payload lists a path, acquire its lease before editing. On lease conflict, do not edit that path; notify the supervisor. Pass the lease token and fencing token to `octopus_worktree_commit`, renew before expiry, and release before task success.
- Without an exclusive lease declaration, work in the isolated worktree and rely on claims/conflict-aware integration; do not acquire a lock just because another task edits the same file.
- Test the change, commit explicit paths with `octopus_worktree_commit`, and transition the task with its actual result.
- For CAO `assign`, send the supervisor a CAO `send_message` after commit and task transition, including `task_id`, result, tests, and commit. For `[CAO Handoff]`, return the result normally and do not send a message.
- Never substitute a worker's `octopus_status` session for the supervisor-provided capability.""",
}


class ProfileSetupError(RuntimeError):
    """Raised when CAO profiles cannot be safely updated."""


class ApiError(ProfileSetupError):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"CAO API returned HTTP {status}: {message}")
        self.status = status


def replace_managed_section(content: str, instructions: str) -> str:
    section = f"{START_MARKER}\n{instructions.strip()}\n{END_MARKER}"
    starts = content.count(START_MARKER)
    ends = content.count(END_MARKER)
    if starts != ends or starts > 1:
        raise ProfileSetupError("profile contains malformed Octopus markers")
    if starts == 1:
        start = content.index(START_MARKER)
        end = content.index(END_MARKER, start) + len(END_MARKER)
        return content[:start] + section + content[end:]
    return content.rstrip() + "\n\n" + section + "\n"


def ensure_cao_mcp_server(content: str, profile: dict[str, Any]) -> str:
    servers = profile.get("mcpServers")
    if isinstance(servers, dict) and "cao-mcp-server" in servers:
        return content

    lines = content.splitlines()
    if not lines or lines[0].strip() != "---":
        raise ProfileSetupError("profile source has no YAML frontmatter")
    try:
        frontmatter_end = next(
            index for index in range(1, len(lines)) if lines[index].strip() == "---"
        )
    except StopIteration as exc:
        raise ProfileSetupError("profile YAML frontmatter is not closed") from exc

    server_lines = [
        "  cao-mcp-server:",
        "    type: stdio",
        "    command: cao-mcp-server",
        "    args: []",
    ]
    mcp_line = next(
        (
            index
            for index in range(1, frontmatter_end)
            if re.match(r"^mcpServers\s*:", lines[index])
        ),
        None,
    )
    if mcp_line is None:
        insert_at = next(
            (
                index
                for index in range(1, frontmatter_end)
                if re.match(r"^(provider|model)\s*:", lines[index])
            ),
            frontmatter_end,
        )
        lines[insert_at:insert_at] = ["mcpServers:", *server_lines]
        return "\n".join(lines) + "\n"

    match = re.match(r"^mcpServers\s*:\s*(.*?)\s*$", lines[mcp_line])
    assert match is not None
    value = match.group(1)
    if value.startswith("{") or value.startswith("["):
        raise ProfileSetupError(
            "cannot safely add cao-mcp-server to inline mcpServers YAML"
        )
    if value and not value.startswith("#") and value not in {"null", "~"}:
        raise ProfileSetupError(
            "cannot safely add cao-mcp-server to this mcpServers declaration"
        )
    if value in {"null", "~"}:
        lines[mcp_line] = "mcpServers:"

    insert_at = mcp_line + 1
    while insert_at < frontmatter_end:
        line = lines[insert_at]
        if line.strip() and not line[0].isspace():
            break
        insert_at += 1
    lines[insert_at:insert_at] = server_lines
    return "\n".join(lines) + "\n"


def _request(
    base_url: str,
    path: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    token = os.environ.get("CAO_API_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(
        f"{base_url.rstrip('/')}{path}", data=data, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            body = response.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise ApiError(exc.code, detail) from exc
    except urllib.error.URLError as exc:
        raise ProfileSetupError(f"cannot reach CAO API: {exc.reason}") from exc
    try:
        value = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ProfileSetupError(f"CAO API returned invalid JSON for {path}") from exc
    if not isinstance(value, dict):
        raise ProfileSetupError(f"CAO API returned an unexpected response for {path}")
    return value


def _load_source(base_url: str, name: str) -> str:
    try:
        source = _request(base_url, f"/agents/profiles/{name}/source")
    except ApiError as exc:
        if exc.status != 404:
            raise
        subprocess.run(["cao", "install", name], check=True)
        source = _request(base_url, f"/agents/profiles/{name}/source")
    content = source.get("content")
    if not isinstance(content, str) or not content:
        raise ProfileSetupError(f"profile {name!r} has no editable source")
    return content


def _save_profile(base_url: str, name: str, content: str) -> None:
    try:
        _request(
            base_url,
            f"/agents/profiles/{name}",
            method="PUT",
            payload={"content": content},
        )
    except ApiError as exc:
        if exc.status != 404:
            raise
        result = _request(
            base_url,
            "/agents/profiles/install",
            method="POST",
            payload={"source": name, "content": content},
        )
        if result.get("success") is not True:
            raise ProfileSetupError(
                f"CAO could not create a local copy of profile {name!r}: "
                f"{result.get('message', 'unknown error')}"
            )


def configure_profiles(base_url: str) -> list[str]:
    prepared: dict[str, tuple[str, str]] = {}
    for name, instructions in PROFILES.items():
        original = _load_source(base_url, name)
        try:
            details = _request(base_url, f"/agents/profiles/{name}")
        except ApiError as exc:
            if exc.status != 404:
                raise
            details = {}
        updated = ensure_cao_mcp_server(original, details)
        updated = replace_managed_section(updated, instructions)
        validation = _request(
            base_url,
            "/agents/profiles/validate",
            method="POST",
            payload={"content": updated},
        )
        if validation.get("valid") is not True:
            raise ProfileSetupError(
                f"profile {name!r} failed validation: {validation}"
            )
        prepared[name] = (original, updated)

    cache_root = Path(
        os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")
    ) / "cao-octopus" / "profile-backups"
    cache_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    cache_root.chmod(0o700)
    timestamp = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    saved: list[str] = []
    for name, (original, updated) in prepared.items():
        if updated == original:
            print(f"{name}: already configured")
            continue
        backup = cache_root / f"{timestamp}-{name}.md"
        backup.write_text(original, encoding="utf-8")
        backup.chmod(0o600)
        _save_profile(base_url, name, updated)
        saved.append(name)
        print(f"{name}: configured (backup: {backup})")

    for name in PROFILES:
        details = _request(base_url, f"/agents/profiles/{name}")
        servers = details.get("mcpServers")
        if not isinstance(servers, dict) or "cao-mcp-server" not in servers:
            raise ProfileSetupError(
                f"profile {name!r} does not expose cao-mcp-server after update"
            )
        source = _load_source(base_url, name)
        if START_MARKER not in source or END_MARKER not in source:
            raise ProfileSetupError(f"profile {name!r} did not retain its instructions")
    return saved


def main() -> int:
    base_url = sys.argv[1] if len(sys.argv) > 1 else os.environ.get(
        "CAO_API_URL", "http://127.0.0.1:9889"
    )
    try:
        configure_profiles(base_url)
    except (ApiError, ProfileSetupError, subprocess.CalledProcessError) as exc:
        print(f"Profile setup failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
