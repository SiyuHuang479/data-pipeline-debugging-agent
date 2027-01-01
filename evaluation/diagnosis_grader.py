"""Shared V3 deterministic rubric, independent of Gemini and Airflow.

This is a diagnosis smoke benchmark, not an LLM judge. Label groups express
AND across groups, OR within a group. A correct cause must be in the root
cause section, not merely mentioned in a recommendation or historical example.
"""
import json
import re
from typing import Any

HEADING = re.compile(
    r"^\s*(?:#{1,6}\s*|\d+[.)]\s*)?(?:\*\*|__)?"
    r"(root cause|evidence|runtime evidence|recommended actions?|knowledge guidance|limitations)"
    r"(?:\*\*|__)?\s*(?::\s*(?:\*\*|__)?\s*(.*)|\s*)$", re.I,
)
KB_REFERENCE = re.compile(r"\[\s*KB:", re.I)


def normalize_afc(text: str) -> dict[str, Any]:
    """Parse the three sections already requested by the V2 AFC prompt.

    Missing headings are not silently replaced with the entire response:
    that would let examples/recommendations accidentally satisfy the rubric.
    """
    sections = {}
    current = None
    for line in text.splitlines():
        match = HEADING.match(line)
        if match:
            current = match.group(1).lower()
            sections.setdefault(current, [])
            if match.group(2):
                sections[current].append(match.group(2))
        elif current:
            sections[current].append(line)
    # Root cause is the agent's claim, not proof. Remove citation markers,
    # not the whole claim: a correct diagnosis can include a KB citation.
    # grade_diagnosis still independently requires exact-run tool log support.
    raw_root = "\n".join(sections.get("root cause", []))
    root_cause = re.sub(r"\[\s*KB:[^\]\r\n]*\]", "", raw_root, flags=re.I).strip()
    # Do not count KB-citing evidence lines as runtime evidence text.
    def section(*names):
        return "\n".join(line for name in names for line in sections.get(name, [])
                         if not KB_REFERENCE.search(line)).strip()
    return {
        "status": "diagnosed" if root_cause else "missing_root_cause",
        "root_cause": root_cause,
        "evidence_text": section("evidence", "runtime evidence"),
        "format_complete": bool({"root cause", "evidence"} <= sections.keys()
                                and {"recommended action", "recommended actions"} & sections.keys()),
    }


def normalize_manual(diagnosis: dict) -> dict[str, Any]:
    return {
        "status": diagnosis["status"],
        "root_cause": diagnosis["root_cause"],
        "evidence_text": "\n".join(e["observation"] for e in diagnosis["runtime_evidence"]),
        "format_complete": True,  # Manual output already passed its schema validator.
    }


def group_matches(text: str, groups: list[list[str]]) -> list[dict]:
    """Boundary-aware matching: 1003 must not match 10030, for example."""
    results = []
    for group in groups:
        matched = [term for term in group if re.search(
            r"(?<![\w])" + re.escape(term) + r"(?![\w])", text, flags=re.I)]
        results.append({"alternatives": group, "matched": matched, "passed": bool(matched)})
    return results


def grade_diagnosis(case: dict, run_id: str, normalized: dict, observations: list[dict]) -> dict:
    """Require the right cause and relevant logs fetched from the exact run.

    Do NOT read evaluator setup logs or KB chunks here: neither was necessarily
    available to this agent. Checking log identity is a provenance proxy;
    this does not establish that every model claim is entailed by the logs.
    """
    root = group_matches(normalized["root_cause"], case["root_cause_groups"])
    root_pass = normalized["status"] == "diagnosed" and all(g["passed"] for g in root)
    detail = group_matches(normalized["root_cause"] + "\n" + normalized["evidence_text"],
                           case["detail_groups"])
    supporting_logs = []
    for obs in observations:
        if obs.get("tool_name") != "tool_get_task_logs" or obs.get("status") != "ok":
            continue
        args = obs.get("arguments", {})
        if args.get("dag_run_id") != run_id or args.get("task_id") != case["expected_failed_task"]:
            continue
        text = json.dumps(obs.get("result"), default=str).casefold()
        if all(k.casefold() in text for k in case["expected_log_keywords"]):
            supporting_logs.append({
                "task_id": args["task_id"], "dag_run_id": args["dag_run_id"],
                "try_number": args.get("try_number"), "evidence_id": obs.get("evidence_id"),
            })
    passed = root_pass and bool(supporting_logs)
    return {
        "status": "PASS" if passed else "FAIL",
        "passed": passed,
        "root_cause_pass": root_pass,
        "root_cause_groups": root,
        "runtime_log_support": bool(supporting_logs),
        "supporting_logs": supporting_logs,
        "detail_groups": detail,
        "detail_coverage": round(sum(g["passed"] for g in detail)/len(detail), 4) if detail else None,
        "failed_task_mentioned_in_evidence": case["expected_failed_task"].casefold()
            in normalized["evidence_text"].casefold(),
        "format_complete": normalized["format_complete"],
    }
