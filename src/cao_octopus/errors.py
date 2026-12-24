"""Standardized error codes for Octopus plugin operations."""

from typing import Any, Dict

ERROR_CODES = {
    "invalid_input": "Invalid tool input or arguments",
    "identity_unavailable": "CAO session identity unavailable",
    "not_found": "Requested resource not found",
    "conflict": "Requested resource is currently locked or conflicts with another operation",
    "backend_error": "Backend/database operation failed",
    "invalid_response": "Malformed response from backend",
    "protocol_error": "Protocol or transport failure",
    "timeout": "Operation timed out",
    "not_configured": "Plugin not configured",
}


def error(code: str, message: str) -> Dict[str, Any]:
    """Return a standardized error envelope."""
    if code not in ERROR_CODES:
        code = "backend_error"
    return {"ok": False, "error": {"code": code, "message": message}}


def success(data: Any = None) -> Dict[str, Any]:
    """Return a standardized success envelope."""
    return {"ok": True, "data": data}
