"""Resolve CAO session identity from the terminal API."""

import asyncio
import os
import re
from typing import Optional

import requests

TERMINAL_ID_RE = re.compile(r"^[0-9a-f]{8}$")
INCARNATION_RE = re.compile(r"^[0-9a-f]{32}$")

ALLOWED_STATUSES = {"idle", "processing", "waiting_user_answer"}


def _default_base_url() -> str:
    host = os.environ.get("CAO_API_HOST", "127.0.0.1")
    port = os.environ.get("CAO_API_PORT", "9889")
    return f"http://{host}:{port}"


def _resolve_sync(
    terminal_id: str, timeout: float, base_url: Optional[str] = None
) -> str:
    """Synchronous resolution of ``CAO_TERMINAL_ID`` to a session incarnation."""
    if not TERMINAL_ID_RE.match(terminal_id):
        raise ValueError("invalid terminal id")
    url = (base_url or _default_base_url()) + f"/terminals/{terminal_id}"
    try:
        response = requests.get(url, timeout=timeout)
    except requests.exceptions.ConnectionError as exc:
        raise ValueError(f"could not reach CAO terminal API: {exc}") from exc
    except requests.exceptions.Timeout as exc:
        raise ValueError(f"CAO terminal API request timed out: {exc}") from exc
    except requests.exceptions.RequestException as exc:
        raise ValueError(f"CAO terminal API request failed: {exc}") from exc
    if response.status_code == 404:
        raise ValueError("terminal not found")
    response.raise_for_status()
    terminal = response.json()
    if not isinstance(terminal, dict) or terminal.get("id") != terminal_id:
        raise ValueError("terminal record mismatch")
    status = terminal.get("status")
    if status is not None and status not in ALLOWED_STATUSES:
        raise ValueError("terminal not active")
    incarnation = terminal.get("session_incarnation_id")
    if not isinstance(incarnation, str) or not INCARNATION_RE.match(incarnation):
        raise ValueError("session incarnation missing or invalid")
    return incarnation


async def resolve_session_incarnation(
    terminal_id: str, timeout: float, base_url: Optional[str] = None
) -> str:
    """Resolve ``CAO_TERMINAL_ID`` to a ``session_incarnation_id``.

    Calls ``GET /terminals/{id}`` on the CAO API and validates the recorded
    session incarnation. Runs the blocking HTTP call in a thread so the
    async event loop is not blocked. Raises on any failure so callers can
    map to an ``identity_unavailable`` error envelope.
    """
    return await asyncio.to_thread(
        _resolve_sync, terminal_id, timeout, base_url
    )
