"""V3 primitives shared by manual orchestration and future graph nodes."""
from __future__ import annotations

import inspect
import json
import re
import time
from collections import deque
from contextlib import redirect_stdout
from dataclasses import dataclass, field
from io import StringIO
from typing import Any, Callable, Literal, get_type_hints

from pydantic import BaseModel, ConfigDict, Field


class RuntimeEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid")
    evidence_id: str = Field(description="ID of a successful runtime tool result, e.g. E1.")
    observation: str = Field(description="Concrete observation supported by that result.")


class KnowledgeGuidance(BaseModel):
    model_config = ConfigDict(extra="forbid")
    chunk_id: str = Field(description="Exact chunk_id returned by knowledge search.")
    guidance: str = Field(description="General interpretation or guidance, not a current-run fact.")


class Diagnosis(BaseModel):
    """Stable interface for evaluation, UI and later remediation planning."""
    model_config = ConfigDict(extra="forbid")
    status: Literal["diagnosed", "no_failure_observed", "insufficient_evidence"]
    root_cause: str
    runtime_evidence: list[RuntimeEvidence]
    knowledge_guidance: list[KnowledgeGuidance]
    recommended_actions: list[str]
    limitations: list[str]


def as_json(value: Any) -> Any:
    """Make tool results JSON-safe, including datetime values."""
    return json.loads(json.dumps(value, ensure_ascii=False, default=str))


@dataclass
class Trace:
    started: float = field(default_factory=time.monotonic)
    events: list[dict[str, Any]] = field(default_factory=list)
    observations: list[dict[str, Any]] = field(default_factory=list)
    steps: int = 0
    stop_reason: str = "not_started"
    live: bool = True

    def add(self, kind: str, **data: Any) -> None:
        self.events.append({"kind": kind, "elapsed_seconds": round(time.monotonic()-self.started, 3),
                            **as_json(data)})
        if self.live:
            # Keep live output concise. Full evidence is stored in the trace.
            message = " ".join(f"{k}={v}" for k, v in data.items()
                               if k in {"name", "step", "attempt", "status", "seconds", "error_type", "stage"})
            print(f"[{kind.upper()}] {message}", flush=True)

    def metrics(self) -> dict[str, Any]:
        return {
            "elapsed_seconds": round(time.monotonic()-self.started, 3),
            "investigation_steps": self.steps,
            "model_attempts": sum(e["kind"] == "model_start" for e in self.events),
            "model_retries": sum(e["kind"] == "retry_wait" for e in self.events),
            "rate_limit_wait_seconds": round(sum(e["seconds"] for e in self.events if e["kind"] == "rate_limit_wait"), 3),
            "retry_wait_seconds": round(sum(e["seconds"] for e in self.events if e["kind"] == "retry_wait"), 3),
            "tool_requests": sum(e["kind"] == "tool_request" for e in self.events),
            "tool_executions": sum(e["kind"] == "tool_finish" for e in self.events),
            "tool_errors": sum(e["kind"] == "tool_finish" and e["status"] == "error" for e in self.events),
            "repeated_tool_requests": sum(e["kind"] == "tool_repeat" for e in self.events),
            "rejected_tool_requests": sum(e["kind"] == "tool_rejected" for e in self.events),
            "stop_reason": self.stop_reason,
        }

    def export(self) -> dict[str, Any]:
        return {"metrics": self.metrics(), "events": self.events, "observations": self.observations}


class RequestLimiter:
    """Conservative rolling budget for generation attempts in one process.

    Keep one instance across benchmark cases; failures also consume budget.
    Other processes and server-side quota still require retry handling.
    """
    def __init__(self, limit: int = 12, window: float = 65,
                 clock: Callable = time.monotonic, sleep: Callable = time.sleep):
        if limit < 1 or window <= 0:
            raise ValueError("limit and window must be positive")
        self.limit, self.window = limit, window
        self.clock, self.sleep = clock, sleep
        self.attempts: deque[float] = deque()

    def acquire(self, trace: Trace) -> None:
        while True:
            now = self.clock()
            while self.attempts and now-self.attempts[0] >= self.window:
                self.attempts.popleft()
            if len(self.attempts) < self.limit:
                self.attempts.append(now)
                return
            delay = max(0.01, self.attempts[0]+self.window-now)
            trace.add("rate_limit_wait", seconds=round(delay, 3))
            self.sleep(delay)


def retry_delay(exc: Exception, attempt: int) -> float | None:
    """Retry only transient, identifiable failures; honor server delay hints."""
    code = getattr(exc, "code", None)
    name = type(exc).__name__
    message = str(exc)
    if code == 429:
        if any(word in message.lower() for word in ("per day", "perday", "daily quota", "daily limit", "requestsperday")):
            return None
        hints = re.findall(r"retry\s+in\s+(\d+(?:\.\d+)?)\s*s", message, re.I)
        hints += re.findall(r"retryDelay['\"]?\s*:\s*['\"](\d+(?:\.\d+)?)s", message, re.I)
        delay = max([5.0 * attempt, *(float(h)+2.0 for h in hints)])
    elif code in {408, 500, 502, 503, 504} or name in {
        "ConnectError", "ConnectTimeout", "ReadTimeout", "WriteTimeout", "PoolTimeout",
        "RemoteProtocolError", "ReadError", "WriteError", "TimeoutError", "ConnectionError",
    }:
        delay = min(15.0, 2.0 ** attempt)
    else:
        return None
    # Do not sit indefinitely on a large quota-reset hint.
    return delay if delay <= 90 else None


class ModelRequester:
    """One logical model request, retried without re-executing prior tools."""
    def __init__(self, limiter: RequestLimiter, max_attempts: int = 3,
                 sleep: Callable = time.sleep):
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        self.limiter, self.max_attempts, self.sleep = limiter, max_attempts, sleep

    def call(self, operation: Callable, trace: Trace, stage: str):
        for attempt in range(1, self.max_attempts + 1):
            self.limiter.acquire(trace)
            trace.add("model_start", stage=stage, attempt=attempt)
            start = time.monotonic()
            try:
                response = operation()
            except Exception as exc:
                trace.add("model_finish", stage=stage, attempt=attempt, status="error",
                          duration_seconds=round(time.monotonic()-start, 3), error_type=type(exc).__name__,
                          error_code=getattr(exc, "code", None))
                delay = retry_delay(exc, attempt)
                if attempt >= self.max_attempts or delay is None:
                    raise
                trace.add("retry_wait", stage=stage, seconds=delay, error_type=type(exc).__name__)
                self.sleep(delay)
            else:
                trace.add("model_finish", stage=stage, attempt=attempt, status="ok",
                          duration_seconds=round(time.monotonic()-start, 3))
                return response
        raise RuntimeError("Unreachable retry state")


class ToolExecutor:
    """Allowlisted, read-only tool dispatch with canonical argument deduplication."""
    def __init__(self, tools: list[Callable], trace: Trace, max_requests: int = 12):
        if max_requests < 1:
            raise ValueError("max_requests must be positive")
        self.tools = {tool.__name__: tool for tool in tools}
        self.trace = trace
        self.max_requests = max_requests
        self.requests = 0
        self.cache: dict[str, dict[str, Any]] = {}

    def execute(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        self.requests += 1
        self.trace.add("tool_request", name=name)
        if self.requests > self.max_requests:
            self.trace.add("tool_rejected", name=name, status="limit")
            return {"status": "error", "error": "Tool request budget exhausted."}
        try:
            tool = self.tools[name]
            bound = inspect.signature(tool).bind(**args)
            bound.apply_defaults()
            # Current V2 tools expose str/int parameters. Reject silent coercion.
            hints = get_type_hints(tool)
            for key, value in bound.arguments.items():
                expected = hints.get(key)
                if expected is int and type(value) is float and value.is_integer():
                    bound.arguments[key] = int(value)
                    continue
                if expected in (str, int, bool, float) and type(value) is not expected:
                    raise TypeError(f"Invalid type for {key}")
            canonical = json.dumps([name, bound.arguments], sort_keys=True, default=str)
        except (KeyError, TypeError, ValueError) as exc:
            self.trace.add("tool_rejected", name=name, error_type=type(exc).__name__)
            return {"status": "error", "error": "Unknown tool or invalid arguments."}
        if canonical in self.cache:
            self.trace.add("tool_repeat", name=name, status="cached")
            return {**self.cache[canonical], "cached": True}

        evidence_id = f"E{len(self.trace.observations)+1}"
        start = time.monotonic()
        self.trace.add("tool_start", name=name)
        try:
            # V2 wrappers print full outputs. Capture that instead of flooding
            # live stdout; the structured result is saved below.
            with redirect_stdout(StringIO()):
                raw = as_json(tool(**bound.arguments))
            failed = isinstance(raw, dict) and (raw.get("status") == "error" or bool(raw.get("error")))
            status = "error" if failed else "ok"
            result = {"status": status, "evidence_id": evidence_id, "result": raw}
        except Exception as exc:
            status = "error"
            result = {"status": status, "evidence_id": evidence_id,
                      "error": f"Tool execution failed: {type(exc).__name__}."}
        self.trace.observations.append({"tool_name": name, "arguments": as_json(bound.arguments), **result})
        self.trace.add("tool_finish", name=name, status=status,
                       duration_seconds=round(time.monotonic()-start, 3))
        self.cache[canonical] = result
        return result


def validate_provenance(diagnosis: Diagnosis, trace: Trace) -> None:
    """Check identity/provenance, not semantic correctness of each claim."""
    runtime_ids = {o["evidence_id"] for o in trace.observations
                   if o["status"] == "ok" and o["tool_name"] != "tool_search_knowledge"}
    knowledge_ids = {chunk["chunk_id"] for o in trace.observations
                     if o["status"] == "ok" and o["tool_name"] == "tool_search_knowledge"
                     and isinstance(o.get("result"), dict)
                     for chunk in o["result"].get("chunks", [])}
    if any(e.evidence_id not in runtime_ids for e in diagnosis.runtime_evidence):
        raise ValueError("Runtime evidence references unknown or non-runtime observations.")
    if any(k.chunk_id not in knowledge_ids for k in diagnosis.knowledge_guidance):
        raise ValueError("Knowledge guidance refers to an unretrieved chunk.")
    if diagnosis.status != "insufficient_evidence" and not diagnosis.runtime_evidence:
        raise ValueError("A definitive diagnosis requires runtime evidence.")
    # Structured knowledge_guidance is the only citation channel. Do not
    # allow free-text KB citations to bypass the provenance audit.
    free_text = [diagnosis.root_cause, *diagnosis.recommended_actions, *diagnosis.limitations,
                 *(e.observation for e in diagnosis.runtime_evidence),
                 *(k.guidance for k in diagnosis.knowledge_guidance)]
    if any(re.search(r"\[\s*KB:", text) for text in free_text):
        raise ValueError("Use structured knowledge_guidance instead of inline citations.")
    if not diagnosis.root_cause.strip():
        raise ValueError("Root cause/status explanation must not be empty.")
    if any(not e.observation.strip() for e in diagnosis.runtime_evidence):
        raise ValueError("Runtime observations must not be empty.")
    if any(not k.guidance.strip() for k in diagnosis.knowledge_guidance):
        raise ValueError("Knowledge guidance must not be empty.")


def render_diagnosis(diagnosis: Diagnosis) -> str:
    """Human-readable view; JSON remains the canonical diagnosis."""
    evidence = "\n".join(f"- [{e.evidence_id}] {e.observation}" for e in diagnosis.runtime_evidence)
    knowledge = "\n".join(f"- [KB:{k.chunk_id}] {k.guidance}" for k in diagnosis.knowledge_guidance)
    actions = "\n".join(f"- {action}" for action in diagnosis.recommended_actions)
    limitations = "\n".join(f"- {item}" for item in diagnosis.limitations)
    return (f"Status: {diagnosis.status}\n\nRoot Cause\n{diagnosis.root_cause}\n\n"
            f"Evidence\n{evidence or '(none)'}\n\nKnowledge Guidance\n{knowledge or '(none)'}\n\n"
            f"Recommended Action\n{actions or '(none)'}\n\nLimitations\n{limitations or '(none)'}")
