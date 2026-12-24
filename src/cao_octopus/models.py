"""Pydantic models for Octopus domain entities."""

from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


class Plan(BaseModel):
    plan_id: str = Field(min_length=1, max_length=128)
    run_id: Optional[str] = Field(default=None, max_length=128)
    version: int = Field(ge=0)
    step_ids: Any
    recovery_policy: Any
    resolved_inputs: Any
    content_hash: str = Field(min_length=64, max_length=64)
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    @field_validator("content_hash")
    @classmethod
    def _hash_hex(cls, v: str) -> str:
        if len(v) != 64 or any(c not in "0123456789abcdef" for c in v):
            raise ValueError("content_hash must be 64 lowercase hex chars")
        return v


class Task(BaseModel):
    task_id: str = Field(min_length=1, max_length=128)
    plan_id: str = Field(min_length=1, max_length=128)
    status: str
    owner: Optional[str] = Field(default=None, max_length=128)
    attempts: int = Field(ge=0)
    content_hash: str = Field(min_length=64, max_length=64)
    parent_task_id: Optional[str] = Field(default=None, max_length=128)
    root_task_id: Optional[str] = Field(default=None, max_length=128)
    payload: Optional[Any] = None
    available_at: Optional[datetime] = None
    lease_until: Optional[datetime] = None
    last_error: Optional[str] = None
    updated_at: Optional[datetime] = None

    @field_validator("content_hash")
    @classmethod
    def _hash_hex(cls, v: str) -> str:
        if len(v) != 64 or any(c not in "0123456789abcdef" for c in v):
            raise ValueError("content_hash must be 64 lowercase hex chars")
        return v

    @field_validator("status")
    @classmethod
    def _valid_status(cls, v: str) -> str:
        allowed = {"pending", "leased", "succeeded", "retry_wait", "dead"}
        if v not in allowed:
            raise ValueError(f"status must be one of {sorted(allowed)}")
        return v


class Lease(BaseModel):
    task_id: str = Field(min_length=1, max_length=128)
    owner: str = Field(min_length=1, max_length=128)
    lease_until: datetime
    renewed_at: datetime
    content_hash: str = Field(min_length=64, max_length=64)

    @field_validator("content_hash")
    @classmethod
    def _hash_hex(cls, v: str) -> str:
        if len(v) != 64 or any(c not in "0123456789abcdef" for c in v):
            raise ValueError("content_hash must be 64 lowercase hex chars")
        return v


class Outcome(BaseModel):
    outcome_id: str = Field(min_length=1, max_length=128)
    run_id: Optional[str] = Field(default=None, max_length=128)
    success: bool
    score: Optional[float] = None
    created_at: Optional[datetime] = None
    content_hash: str = Field(min_length=64, max_length=64)
    session_name: Optional[str] = Field(default=None, max_length=255)
    workflow_name: Optional[str] = Field(default=None, max_length=255)
    agent_profile: Optional[str] = Field(default=None, max_length=128)
    source_terminal_id: Optional[str] = Field(default=None, max_length=8)

    @field_validator("content_hash")
    @classmethod
    def _hash_hex(cls, v: str) -> str:
        if len(v) != 64 or any(c not in "0123456789abcdef" for c in v):
            raise ValueError("content_hash must be 64 lowercase hex chars")
        return v


class HashResult(BaseModel):
    content_hash: str
    length: int = 64
