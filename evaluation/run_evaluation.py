"""Evaluate diagnosis with/without RAG against controlled Airflow incidents.

Run only in the project's dedicated demo environment: the evaluator replaces
input CSVs, triggers DAGs and sends tool observations to Gemini.
"""
import argparse
import io
import json
import re
import shutil
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))

from airflow_tools import (  # noqa: E402
    trigger_pipeline, wait_for_pipeline, get_task_instances, get_task_logs,
)
from dataset_config import load_dataset_config  # noqa: E402
from debug_agent_afc import MODEL, debug_pipeline  # noqa: E402

CASES_FILE = ROOT / "evaluation" / "cases.json"
# Keep the old results.json and standalone retrieval_results.json untouched.
RESULTS_FILES = {
    "off": ROOT / "evaluation" / "results_without_rag.json",
    "on": ROOT / "evaluation" / "results_with_rag.json",
    "both": ROOT / "evaluation" / "rag_comparison_results.json",
}
# Accept individual and grouped citations, e.g. [KB:x] or [KB:x, KB:y].
# Restrict matching to bracketed KB references, so ordinary mentions of IDs
# in prose are not counted as citations.
CITATION_GROUP_PATTERN = re.compile(r"\[\s*KB:[^\]\r\n]*\]")
CITATION_ID_PATTERN = re.compile(r"\bKB:([A-Za-z0-9_-]+)")


def resolve_path(path_string: str) -> Path:
    path = Path(path_string)
    return path if path.is_absolute() else ROOT / path


def load_cases() -> list[dict[str, Any]]:
    with CASES_FILE.open(encoding="utf-8") as file:
        return json.load(file)


def evaluate_diagnosis(diagnosis: str, keyword_groups: list[list[str]]) -> tuple[bool, list[dict[str, Any]]]:
    """Preserve the existing deterministic keyword grader for comparability.

    Keyword matches are only a smoke-test proxy for diagnosis quality.
    They do not establish causal correctness or citation faithfulness.
    """
    diagnosis_lower = diagnosis.lower()
    group_results = []
    for group in keyword_groups:
        matched = [word for word in group if word.lower() in diagnosis_lower]
        group_results.append({"keywords": group, "matched": matched, "passed": bool(matched)})
    return all(result["passed"] for result in group_results), group_results


def verify_pipeline_failure(dag_id: str, dag_run_id: str, expected_failed_task: str,
                            expected_log_keywords: list[str]) -> dict[str, Any]:
    """Verify the injected incident before grading either agent variant."""
    task_instances = get_task_instances(dag_id, dag_run_id)
    expected_task = next(
        (task for task in task_instances if task["task_id"] == expected_failed_task), None,
    )
    if expected_task is None:
        return {"passed": False, "reason": f"Expected task '{expected_failed_task}' was not found."}
    if expected_task["state"] != "failed":
        return {
            "passed": False,
            "reason": f"Expected task '{expected_failed_task}' to fail, but state was '{expected_task['state']}'.",
        }
    try_number = expected_task.get("try_number", 1) or 1
    log_result = get_task_logs(dag_id, dag_run_id, expected_failed_task, try_number)
    log_text = json.dumps(log_result, default=str).lower()
    missing = [keyword for keyword in expected_log_keywords if keyword.lower() not in log_text]
    if missing:
        return {
            "passed": False,
            "reason": "Expected incident log keywords were missing.",
            "missing_log_keywords": missing,
        }
    return {"passed": True, "reason": "Synthetic incident produced the expected pipeline failure."}


def summarize_retrieval(diagnosis: str, rag_events: list[dict[str, Any]]) -> dict[str, Any]:
    """Audit citation IDs against chunks returned during this diagnosis.

    This verifies provenance/existence only, not whether the quoted chunk
    supports the sentence in which the model cited it.
    """
    returned = sorted({chunk["chunk_id"] for event in rag_events for chunk in event["chunks"]})
    cited = sorted({
        chunk_id
        for group in CITATION_GROUP_PATTERN.findall(diagnosis)
        for chunk_id in CITATION_ID_PATTERN.findall(group)
    })
    return {
        "search_calls": len(rag_events),
        "successful_searches": sum(event["status"] == "ok" for event in rag_events),
        "empty_searches": sum(event["status"] == "empty" for event in rag_events),
        "search_errors": sum(event["status"] == "error" for event in rag_events),
        "retrieved_chunk_ids": returned,
        "cited_chunk_ids": cited,
        "unretrieved_citation_ids": sorted(set(cited) - set(returned)),
    }


def evaluate_agent(case: dict[str, Any], dag_run_id: str, mode: str,
                   setup_elapsed_seconds: float) -> dict[str, Any]:
    """Run one agent variant without triggering another DAG or changing input."""
    dataset_name = case["dataset"]
    question = (
        f"Investigate Airflow DAG run {dag_run_id} for the {dataset_name} dataset. "
        "Determine the root cause of the failure using evidence from the available tools. "
        "Do not investigate a different DAG run."
    )
    # Each variant has an independent Gemini conversation and retrieval trace.
    rag_events: list[dict[str, Any]] = []
    trace_buffer = io.StringIO()
    diagnosis = ""
    started_at = time.monotonic()
    result = {
        "case": case["name"],
        "dataset": dataset_name,
        "dag_run_id": dag_run_id,
        "rag_mode": mode,
        "setup_elapsed_seconds": round(setup_elapsed_seconds, 2),
    }
    try:
        with redirect_stdout(trace_buffer):
            diagnosis = debug_pipeline(
                question=question, dataset_name=dataset_name,
                run_id=dag_run_id, enable_rag=(mode == "on"), rag_events=rag_events,
            )
        passed, keyword_results = evaluate_diagnosis(diagnosis, case["diagnosis_keyword_groups"])
        result.update({
            "status": "PASS" if passed else "FAIL",
            "passed": passed,
            "diagnosis": diagnosis,
            "keyword_results": keyword_results,
        })
    except Exception as exc:
        result.update({"status": "ERROR", "passed": None, "error": f"{type(exc).__name__}: {exc}"})
    # Preserve partial traces even if Gemini fails after one or more tool calls.
    result["diagnosis_elapsed_seconds"] = round(time.monotonic() - started_at, 2)
    result["agent_trace"] = trace_buffer.getvalue()
    result["rag_events"] = rag_events
    result["retrieval"] = summarize_retrieval(diagnosis, rag_events)
    print(f"\n--- RAG {mode.upper()} ---")
    print(result["agent_trace"])
    print(diagnosis if diagnosis else result.get("error", "No diagnosis."))
    print(f"RESULT: {result['status']}")
    return result


def run_case(case: dict[str, Any], modes: tuple[str, ...] = ("off",),
             *, evaluate_variant=None) -> list[dict[str, Any]]:
    """Install a fixture once; both variants inspect the SAME failed run.

    The healthy fixture is restored only after all selected variants finish.
    Run serially: changing CSV inputs concurrently would invalidate evidence.
    """
    case_name, dataset_name = case["name"], case["dataset"]
    print(f"\n{'=' * 60}\nCASE: {case_name}\nDATASET: {dataset_name}\n{'=' * 60}")
    dag_run_id = None
    setup_started = time.monotonic()
    restore_needed = False
    setup_check = None
    try:
        config = load_dataset_config(dataset_name)
        dag_id = config["dag_id"]
        input_path = resolve_path(config["input"]["path"])
        incident_fixture = resolve_path(case["fixture"])
        healthy_fixture = resolve_path(case["healthy_fixture"])
        # Check fixture existence before overwriting the demo input.
        for path in (incident_fixture, healthy_fixture):
            if not path.is_file():
                raise FileNotFoundError(f"Missing evaluation fixture: {path}")
        restore_needed = True
        shutil.copyfile(incident_fixture, input_path)
        print(f"Installed fixture: {incident_fixture}")

        dag_run_id = trigger_pipeline(dag_id)["dag_run_id"]
        print(f"Triggered DAG run: {dag_run_id}")
        final_state = wait_for_pipeline(dag_id, dag_run_id)["state"]
        print(f"Final state: {final_state}")
        if final_state != "failed":
            raise RuntimeError(f"Expected a failed DAG run; got {final_state!r}.")

        setup_check = verify_pipeline_failure(
            dag_id, dag_run_id, case["expected_failed_task"], case.get("expected_log_keywords", []),
        )
        if not setup_check["passed"]:
            raise RuntimeError("Evaluation fixture did not produce the expected task/log evidence.")
        elapsed = time.monotonic() - setup_started
        runner = evaluate_variant or evaluate_agent
        return [runner(case, dag_run_id, mode, elapsed) for mode in modes]
    except Exception as exc:
        # A fixture/setup failure is an ERROR for each selected variant, not a FAIL.
        error = f"{type(exc).__name__}: {exc}"
        print(f"SETUP ERROR: {error}")
        return [
            {
                "case": case_name, "dataset": dataset_name, "dag_run_id": dag_run_id,
                "rag_mode": mode, "status": "ERROR", "passed": None,
                "error": error, "setup_check": setup_check,
            }
            for mode in modes
        ]
    finally:
        if restore_needed:
            # Let a failed restoration abort the benchmark rather than continue
            # using a contaminated environment.
            shutil.copyfile(healthy_fixture, input_path)
            print(f"Restored healthy fixture for dataset: {dataset_name}")


def summarize_mode(results: list[dict[str, Any]]) -> dict[str, Any]:
    passed = sum(r["status"] == "PASS" for r in results)
    failed = sum(r["status"] == "FAIL" for r in results)
    errors = sum(r["status"] == "ERROR" for r in results)
    evaluated = passed + failed
    times = [r["diagnosis_elapsed_seconds"] for r in results if r["status"] in {"PASS", "FAIL"}
             and "diagnosis_elapsed_seconds" in r]
    return {
        "total_cases": len(results),
        "evaluated_cases": evaluated,
        "passed": passed,
        "failed": failed,
        "errors": errors,
        "completed_accuracy": round(passed / evaluated, 4) if evaluated else None,
        "mean_diagnosis_seconds": round(sum(times) / len(times), 2) if times else None,
        "cases_with_successful_search": sum(r.get("retrieval", {}).get("successful_searches", 0) > 0
                                            for r in results),
        "search_errors": sum(r.get("retrieval", {}).get("search_errors", 0) for r in results),
        "cases_with_unknown_citations": sum(bool(r.get("retrieval", {}).get("unretrieved_citation_ids"))
                                            for r in results),
    }


def compare_paired(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Compare only cases completed in both modes on the same DAG run."""
    pairs = {}
    for result in results:
        key = (result["case"], result["dataset"], result["dag_run_id"])
        pairs.setdefault(key, {})[result["rag_mode"]] = result

    improved, regressed, tied_pass, tied_fail, excluded = [], [], [], [], []
    for (case, dataset, run_id), pair in pairs.items():
        label = {"case": case, "dataset": dataset, "dag_run_id": run_id}
        if (not {"on", "off"} <= pair.keys()
                or any(pair[mode]["status"] not in {"PASS", "FAIL"} for mode in ("on", "off"))):
            excluded.append(label)
            continue
        before, after = pair["off"]["passed"], pair["on"]["passed"]
        if after and not before:
            improved.append(label)
        elif before and not after:
            regressed.append(label)
        elif after:
            tied_pass.append(label)
        else:
            tied_fail.append(label)

    count = len(improved) + len(regressed) + len(tied_pass) + len(tied_fail)
    return {
        "paired_cases": count,
        "excluded_cases": excluded,
        "improved": improved,
        "regressed": regressed,
        "both_pass": tied_pass,
        "both_fail": tied_fail,
        "paired_accuracy_with_rag": round((len(improved) + len(tied_pass)) / count, 4) if count else None,
        "paired_accuracy_without_rag": round((len(regressed) + len(tied_pass)) / count, 4) if count else None,
        "paired_accuracy_delta": round((len(improved) - len(regressed)) / count, 4) if count else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rag-mode", choices=("off", "on", "both"), default="off",
                        help="Select runtime-only, RAG-enabled, or paired evaluation. Default: off.")
    parser.add_argument("--case", action="append", help="Run only this named case (repeatable).")
    parser.add_argument("--output", type=Path, help="Optional custom JSON output path.")
    args = parser.parse_args()

    cases = load_cases()
    if args.case:
        unknown = set(args.case) - {case["name"] for case in cases}
        if unknown:
            parser.error(f"Unknown case(s): {', '.join(sorted(unknown))}")
        cases = [case for case in cases if case["name"] in args.case]
    if not cases:
        parser.error("No cases selected.")

    results = []
    for index, case in enumerate(cases):
        # Alternate order in paired mode to reduce systematic first/second-call bias.
        modes = (("off", "on") if index % 2 == 0 else ("on", "off")) if args.rag_mode == "both" else (args.rag_mode,)
        results.extend(run_case(case, modes))

    selected_modes = ("off", "on") if args.rag_mode == "both" else (args.rag_mode,)
    summary = {
        mode: summarize_mode([result for result in results if result["rag_mode"] == mode])
        for mode in selected_modes
    }
    output = {
        "model": MODEL,
        "rag_mode": args.rag_mode,
        "grader": "existing diagnosis keyword groups (smoke-test proxy)",
        "summary": summary,
        "results": results,
    }
    if args.rag_mode == "both":
        output["paired_comparison"] = compare_paired(results)

    output_path = args.output or RESULTS_FILES[args.rag_mode]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as file:
        json.dump(output, file, ensure_ascii=False, indent=2)

    print(f"\n{'=' * 60}\nEVALUATION SUMMARY\n{'=' * 60}")
    print(json.dumps(summary, indent=2))
    if args.rag_mode == "both":
        print("\nPAIRED COMPARISON")
        print(json.dumps(output["paired_comparison"], indent=2))
    print(f"\nResults written to: {output_path}")


if __name__ == "__main__":
    main()
