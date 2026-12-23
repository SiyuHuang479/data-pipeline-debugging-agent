"""Fail-closed tool-level policy. No mutation or approval execution in V3.3A."""
from enum import Enum

from agent_reliability import ToolExecutor


class PermissionDecision(str, Enum):
    ALLOW = "allow"
    ASK = "ask"
    DENY = "deny"


READ_ONLY_TOOLS = frozenset({
    "tool_get_pipeline_runs", "tool_get_task_instances", "tool_get_task_logs",
    "tool_inspect_dataset", "tool_validate_data_contract",
    "tool_get_target_table_schema", "tool_run_sql", "tool_search_knowledge",
})
# Future write tools are deliberately not registered or executable today.
APPROVAL_REQUIRED = frozenset({"tool_trigger_pipeline", "tool_rerun_pipeline", "tool_apply_fix"})


class PermissionManager:
    def __init__(self, run_id: str, rag_enabled: bool):
        self.run_id = run_id
        self.rag_enabled = rag_enabled

    def decide(self, name: str, args: dict) -> PermissionDecision:
        if name in APPROVAL_REQUIRED:
            return PermissionDecision.ASK
        if name not in READ_ONLY_TOOLS:
            return PermissionDecision.DENY
        if name == "tool_search_knowledge" and not self.rag_enabled:
            return PermissionDecision.DENY
        if name in {"tool_get_task_instances", "tool_get_task_logs"}:
            if args.get("dag_run_id") != self.run_id:
                return PermissionDecision.DENY
        return PermissionDecision.ALLOW


class PermissionedExecutor(ToolExecutor):
    """Permission gate cannot be bypassed by a hook or cached response."""
    def __init__(self, tools, trace, max_requests, policy):
        super().__init__(tools, trace, max_requests)
        self.policy = policy

    def execute(self, name, args):
        # The shared executor still checks the budget, signatures and types.
        if self.requests >= self.max_requests:
            return super().execute(name, args)
        decision = self.policy.decide(name, args)
        self.trace.add("permission_decision", name=name, status=decision.value)
        if decision != PermissionDecision.ALLOW:
            self.requests += 1
            self.trace.add("tool_request", name=name)
            self.trace.add("tool_rejected", name=name, status=decision.value)
            return {"status": "error", "error": (
                "Human approval workflow is not enabled." if decision == PermissionDecision.ASK
                else "Tool denied by the read-only, run-scoped permission policy."
            )}
        return super().execute(name, args)
