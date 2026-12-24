"""Resolve CAO session identity from the terminal API."""

import asyncio
import os
import re
import time
from pathlib import Path
from typing import Optional

import requests

TERMINAL_ID_RE = re.compile(r"^[0-9a-f]{8}$")
INCARNATION_RE = re.compile(r"^[0-9a-f]{32}$")

ALLOWED_STATUSES = {"idle", "processing", "waiting_user_answer"}
MAX_CALLER_CHAIN_DEPTH = 16


def _default_base_url() -> str:
    host = os.environ.get("CAO_API_HOST", "127.0.0.1")
    port = os.environ.get("CAO_API_PORT", "9889")
    return f"http://{host}:{port}"


def _resolve_sync(
    terminal_id: str, timeout: float, base_url: Optional[str] = None
) -> str:
    """Resolve a terminal to the session incarnation of its root caller."""
    if not TERMINAL_ID_RE.match(terminal_id):
        raise ValueError("invalid terminal id")
    api_url = base_url or _default_base_url()
    deadline = time.monotonic() + timeout
    current_id = terminal_id
    visited: set[str] = set()

    for depth in range(MAX_CALLER_CHAIN_DEPTH):
        if current_id in visited:
            raise ValueError("terminal caller chain contains a cycle")
        visited.add(current_id)

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ValueError("CAO terminal API request timed out")

        url = f"{api_url}/terminals/{current_id}"
        try:
            response = requests.get(url, timeout=remaining)
        except requests.exceptions.ConnectionError as exc:
            raise ValueError(f"could not reach CAO terminal API: {exc}") from exc
        except requests.exceptions.Timeout as exc:
            raise ValueError(f"CAO terminal API request timed out: {exc}") from exc
        except requests.exceptions.RequestException as exc:
            raise ValueError(f"CAO terminal API request failed: {exc}") from exc
        if response.status_code == 404:
            label = "terminal" if depth == 0 else "caller terminal"
            raise ValueError(f"{label} not found")
        response.raise_for_status()
        terminal = response.json()
        if not isinstance(terminal, dict) or terminal.get("id") != current_id:
            raise ValueError("terminal record mismatch")

        if depth == 0:
            status = terminal.get("status")
            if status is not None and status not in ALLOWED_STATUSES:
                raise ValueError("terminal not active")

        incarnation = terminal.get("session_incarnation_id")
        if not isinstance(incarnation, str) or not INCARNATION_RE.match(incarnation):
            raise ValueError("session incarnation missing or invalid")

        caller_id = terminal.get("caller_id")
        if caller_id is None:
            return incarnation
        if not isinstance(caller_id, str) or not TERMINAL_ID_RE.match(caller_id):
            raise ValueError("caller terminal id missing or invalid")
        current_id = caller_id

    raise ValueError("terminal caller chain exceeds maximum depth")


async def resolve_session_incarnation(
    terminal_id: str, timeout: float, base_url: Optional[str] = None
) -> str:
    """Resolve ``CAO_TERMINAL_ID`` to a ``session_incarnation_id``.

    Follows CAO's verified ``caller_id`` chain to the root terminal so child
    workers share their caller's task namespace. Unrelated root sessions remain
    isolated. Runs blocking HTTP calls in a thread and raises on failures so
    callers can map to an ``identity_unavailable`` error envelope.
    """
    return await asyncio.to_thread(
        _resolve_sync, terminal_id, timeout, base_url
    )


def _resolve_working_directory_sync(
    terminal_id: str, timeout: float, base_url: Optional[str] = None
) -> str:
    if not TERMINAL_ID_RE.fullmatch(terminal_id):
        raise ValueError("invalid terminal id")
    api_url = base_url or _default_base_url()
    url = f"{api_url}/terminals/{terminal_id}/working-directory"
    try:
        response = requests.get(url, timeout=timeout)
    except requests.exceptions.ConnectionError as exc:
        raise ValueError(f"could not reach CAO terminal API: {exc}") from exc
    except requests.exceptions.Timeout as exc:
        raise ValueError(f"CAO terminal API request timed out: {exc}") from exc
    except requests.exceptions.RequestException as exc:
        raise ValueError(f"CAO terminal API request failed: {exc}") from exc
    if response.status_code == 404:
        raise ValueError("terminal working directory not found")
    response.raise_for_status()
    data = response.json()
    value = data.get("working_directory") if isinstance(data, dict) else None
    if not isinstance(value, str) or not value:
        raise ValueError("terminal working directory is missing")
    path = Path(value).expanduser()
    if not path.is_absolute() or not path.is_dir():
        raise ValueError("terminal working directory is not an existing absolute directory")
    return str(path.resolve())


async def resolve_terminal_working_directory(
    terminal_id: str, timeout: float, base_url: Optional[str] = None
) -> str:
    """Resolve the current CAO terminal pane's validated working directory."""
    return await asyncio.to_thread(
        _resolve_working_directory_sync, terminal_id, timeout, base_url
    )
