"""Deterministic investigation checklist derived from trusted tool identities.

A tool returning successfully is not necessarily evidence of a failure. Inspect
the actual run/task/log fields, not the model's claims or historical knowledge.
The checks establish evidence coverage, not semantic proof of root cause.
"""
from __future__ import annotations


def _nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def _positive_try(value):
    return value if type(value) is int and value > 0 else None


def _log_has_error(result):
    if not isinstance(result, dict):
        return False
    errors = result.get("errors")
    events = result.get("events")
    return (
        isinstance(errors, list) and any(
            isinstance(err, dict) and _nonempty(err.get("message"))
            for err in errors
        )
    ) or (
        isinstance(events, list) and any(
            isinstance(event, dict)
            and str(event.get("level", "")).lower() in {"error", "critical", "fatal"}
            and _nonempty(event.get("event"))
            for event in events
        )
    )


def assess_goal(observations, run_id):
    """Build a stable checklist and citation groups from committed observations.

    Success needs exact DAG success metadata; failure needs exact task states
    and error-bearing logs for every directly failed task (not upstream_failed).
    Match attempt when it is available. No RAG result counts toward this gate.
    """
    ok = [o for o in observations if o.get("status") == "ok"
          and _nonempty(o.get("evidence_id"))]
    run_rows = []
    instances = []
    logs = []
    for o in ok:
        name, args, value = o.get("tool_name"), o.get("arguments", {}), o.get("result")
        if name == "tool_get_pipeline_runs" and isinstance(value, list):
            for row in value:
                if isinstance(row, dict) and row.get("dag_run_id") == run_id:
                    run_rows.append((row, o["evidence_id"]))
        elif (name == "tool_get_task_instances" and args.get("dag_run_id") == run_id
              and isinstance(value, list) and value and all(
                  isinstance(row, dict) and _nonempty(row.get("task_id"))
                  and (row.get("state") is None or _nonempty(row.get("state"))) for row in value)):
            instances.append((value, o["evidence_id"]))
        elif (name == "tool_get_task_logs" and args.get("dag_run_id") == run_id
              and isinstance(value, dict) and value.get("dag_run_id") == run_id
              and value.get("task_id") == args.get("task_id")
              and value.get("try_number") == args.get("try_number", 1)
              and _log_has_error(value)):
            logs.append((args, o["evidence_id"]))

    run_state = run_rows[-1][0].get("state") if run_rows else None
    run_evidence = [eid for row, eid in run_rows if row.get("state") == run_state]
    tasks, task_evidence = instances[-1] if instances else ([], None)
    failed = {(row["task_id"], _positive_try(row.get("try_number")))
              for row in tasks if row["state"] == "failed"}

    plan, gaps, groups = [], [], []
    def add(key, label, status, ids=(), next_tool=None):
        # Task identifiers and evidence IDs are data, not executable instructions.
        item = {"task_id": key, "label": label, "status": status,
                "evidence_ids": list(dict.fromkeys(ids))}
        if next_tool:
            item["next_tool"] = next_tool
        plan.append(item)
        if status == "pending":
            gaps.append(label)

    # A nonterminal/conflicting run is not a confirmed historical failure.
    conflict = run_state == "success" and bool(failed)
    nonterminal = run_state is not None and run_state not in {"success", "failed"}
    if conflict or nonterminal:
        add("classify_run", "Run status is nonterminal or conflicts with task states.",
            "pending", run_evidence, {"name": "tool_get_pipeline_runs", "arguments": {}})
    elif run_state == "success":
        add("classify_run", "Confirm exact DAG run succeeded.", "completed", run_evidence)
        add("inspect_failed_tasks", "Inspect directly failed tasks.", "not_applicable")
        groups.append(run_evidence)
        return plan, {"ready": True, "expected_status": "no_failure_observed",
                      "gaps": [], "required_evidence_groups": groups}
    elif failed or run_state == "failed":
        add("classify_run", "Establish failure from the selected run.", "completed",
            run_evidence + ([task_evidence] if task_evidence else []))
    else:
        add("classify_run", "Establish whether selected DAG run succeeded or failed.",
            "pending", next_tool={"name": "tool_get_pipeline_runs", "arguments": {}})

    if not failed:
        add("inspect_failed_tasks", "Identify directly failed tasks in the exact run.",
            "pending" if run_state == "failed" or not tasks else "not_applicable",
            [task_evidence] if task_evidence else [],
            {"name": "tool_get_task_instances", "arguments": {"dag_run_id": run_id}})
    else:
        add("inspect_failed_tasks", "Identify directly failed tasks (not upstream_failed).",
            "completed", [task_evidence])
        groups.append([task_evidence])
        for task_id, attempt in sorted(failed, key=lambda x: (x[0], x[1] or 0)):
            matching = [eid for args, eid in logs if args.get("task_id") == task_id
                        and (attempt is None or args.get("try_number", 1) == attempt)]
            add("logs:" + task_id + ":" + str(attempt or "unknown"),
                "Fetch error evidence for failed task " + task_id,
                "completed" if matching else "pending", matching,
                {"name": "tool_get_task_logs", "arguments": {
                    "dag_run_id": run_id, "task_id": task_id, "try_number": attempt or 1}})
            if matching:
                groups.append(matching)

    ready = bool(failed) and not gaps and not conflict and not nonterminal
    return plan, {"ready": ready, "expected_status": "diagnosed" if ready else None,
                  "gaps": gaps, "required_evidence_groups": groups}


def verify_diagnosis_goal(diagnosis, goal):
    """Require coverage of evidence groups, even if another valid ID is cited."""
    if diagnosis.status == "insufficient_evidence":
        return
    if not goal["ready"] or diagnosis.status != goal["expected_status"]:
        raise ValueError("Diagnosis status is inconsistent with verified investigation goal.")
    cited = {e.evidence_id for e in diagnosis.runtime_evidence}
    if any(not cited.intersection(group) for group in goal["required_evidence_groups"]):
        raise ValueError("Diagnosis must cite evidence for each required task/run/log group.")
