"""Versioned session state and lossless Gemini message serialization."""
from __future__ import annotations

import base64
import hashlib
import json
from enum import Enum
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

SCHEMA_VERSION = 1
# Bump this when changing persisted message/loop semantics incompatibly.
RUNTIME_VERSION = "3.3a.1"
ADVANCED_RUNTIME_VERSION = "3.3b.1"


def fingerprint(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def pack(value: Any) -> Any:
    """Preserve binary thought signatures without pickle or lossy str(bytes).

    Escape dictionaries containing our reserved tags so tool data cannot be
    confused with serialization metadata.
    """
    if isinstance(value, bytes):
        return {"__harness_bytes__": base64.b64encode(value).decode("ascii")}
    if isinstance(value, Enum):
        return pack(value.value)
    if isinstance(value, dict):
        if "__harness_bytes__" in value or "__harness_dict__" in value:
            return {"__harness_dict__": [[k, pack(v)] for k, v in value.items()]}
        return {k: pack(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [pack(v) for v in value]
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    raise TypeError(f"Unsupported checkpoint value: {type(value).__name__}")


def unpack(value: Any) -> Any:
    if isinstance(value, list):
        return [unpack(v) for v in value]
    if isinstance(value, dict):
        if set(value) == {"__harness_bytes__"}:
            return base64.b64decode(value["__harness_bytes__"], validate=True)
        if set(value) == {"__harness_dict__"}:
            return {k: unpack(v) for k, v in value["__harness_dict__"]}
        return {k: unpack(v) for k, v in value.items()}
    return value


def dump_content(content) -> dict:
    return pack(content.model_dump(mode="python", exclude_none=True))


def load_content(data: dict, content_type):
    return content_type.model_validate(unpack(data))


class AgentState(BaseModel):
    """Checkpoint only committed state, using a distinct execution status and phase."""
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal[1, 2] = SCHEMA_VERSION
    runtime_version: Literal["3.3a.1", "3.3b.1"] = RUNTIME_VERSION
    session_id: str = Field(default_factory=lambda: uuid4().hex, pattern=r"^[a-f0-9]{32}$")
    revision: int = Field(default=0, ge=0)
    dataset: str
    run_id: str = Field(min_length=1)
    question: str = Field(min_length=1)
    model: str
    rag_enabled: bool
    setup_fingerprint: str
    input_fingerprint: str
    max_steps: int = Field(ge=1)
    max_tool_requests: int = Field(ge=1)
    max_model_attempts: int = Field(ge=1)
    status: Literal["running", "paused", "completed", "failed"] = "running"
    phase: Literal["investigate", "tools", "finalize", "done"] = "investigate"
    messages: list[dict] = Field(default_factory=list)
    observations: list[dict] = Field(default_factory=list)
    events: list[dict] = Field(default_factory=list)
    tool_cache: dict[str, dict] = Field(default_factory=dict)
    tool_requests: int = Field(default=0, ge=0)
    completed_rounds: int = Field(default=0, ge=0)
    consecutive_no_new_evidence: int = Field(default=0, ge=0)
    trace_steps: int = Field(default=0, ge=0)
    elapsed_seconds: float = Field(default=0.0, ge=0)
    stop_reason: str = "not_started"
    pending_calls: list[dict] = Field(default_factory=list)
    pending_results: list[dict] = Field(default_factory=list)
    observations_before_batch: int = Field(default=0, ge=0)
    diagnosis: dict | None = None
    error: str | None = None

    # V3.3B fields have defaults so V3.3A databases remain readable.
    context_budget_bytes: int = Field(default=24000, ge=4096)
    compact_after_rounds: int | None = Field(default=None, ge=1)
    task_plan: list[dict] = Field(default_factory=list)
    goal_status: dict = Field(default_factory=dict)
    goal_redirects: int = Field(default=0, ge=0)
    max_goal_redirects: int = Field(default=2, ge=0)
    goal_feedback: str = ""
    context_stats: dict = Field(default_factory=dict)

    # Optional V4 fields default off for pre-V4 sessions. The retrieved snapshot
    # survives resume even if the historical memory is later archived.
    memory_enabled: bool = False
    memory_retrieved: bool = False
    related_incidents: list[dict] = Field(default_factory=list)
    memory_presented_ids: list[str] = Field(default_factory=list)

    @property
    def advanced(self) -> bool:
        return self.runtime_version == ADVANCED_RUNTIME_VERSION

    @property
    def model_attempts(self) -> int:
        return sum(event.get("kind") == "model_start" for event in self.events)
