"""V3.2: compare AFC and manual orchestration on identical failed DAG runs.

Only use in the dedicated demo environment. The inherited run_case harness
temporarily replaces input CSVs and triggers Airflow DAGs, then restores the
healthy CSV. Do not run this concurrently with another evaluator.
"""
import argparse
import io
import json
import time
from contextlib import redirect_stdout
from pathlib import Path

from run_evaluation import ROOT, run_case, summarize_mode, summarize_retrieval, debug_pipeline, MODEL
from debug_agent_manual import ManualAgent
from diagnosis_grader import normalize_afc, normalize_manual, grade_diagnosis

CASES = ROOT / "evaluation" / "cases_v3.json"
ENGINES = ("afc", "manual")


def load_benchmark():
    cases = json.loads(CASES.read_text(encoding="utf-8"))
    names = set()
    for case in cases:
        if case["name"] in names:
            raise ValueError(f"Duplicate case: {case['name']}")
        names.add(case["name"])
        for key in ("root_cause_groups", "detail_groups"):
            groups = case[key]
            if not isinstance(groups, list) or (key == "root_cause_groups" and not groups):
                raise ValueError(f"Missing {key}: {case['name']}")
            if any(not isinstance(g, list) or not g or
                   any(not isinstance(t, str) or not t.strip() for t in g) for g in groups):
                raise ValueError(f"Invalid label group: {case['name']}")
        if not case["expected_log_keywords"]:
            raise ValueError(f"Missing log verification labels: {case['name']}")
        for key in ("fixture", "healthy_fixture"):
            if not (ROOT / case[key]).is_file():
                raise FileNotFoundError(case[key])
    return cases


def retrieval_from_manual(result):
    events = []
    for obs in result.get("observations", []):
        if obs.get("tool_name") != "tool_search_knowledge":
            continue
        raw = obs.get("result", {}) or {}
        events.append({
            "status": "error" if obs["status"] == "error" else raw.get("status", "empty"),
            "chunks": raw.get("chunks", []),
        })
    return summarize_retrieval(result.get("diagnosis_text", ""), events)


def make_evaluator(agent, rag_enabled, cooldown_seconds=65):
    """Keep the base AFC implementation unchanged; instrument returned tools.

    Cooldown is outside diagnosis timing and reduces quota carryover between
    consecutive agents. It does not guarantee that API quotas cannot be hit.
    """
    last_finished = None

    def evaluate(case, run_id, engine, setup_elapsed):
        nonlocal last_finished
        result = {
            "case": case["name"], "dataset": case["dataset"], "dag_run_id": run_id,
            "engine": engine, "rag_mode": "on" if rag_enabled else "off",
            "setup_elapsed_seconds": round(setup_elapsed, 2),
        }
        if last_finished is not None:
            wait = max(0, cooldown_seconds - (time.monotonic() - last_finished))
            if wait:
                print(f"Shared API cooldown: {wait:.1f}s", flush=True)
                time.sleep(wait)
        print(f"\n--- {engine.upper()} ---", flush=True)
        observations, rag_events = [], []
        raw_trace = io.StringIO()
        start = time.monotonic()
        try:
            question = (
                f"Investigate Airflow DAG run {run_id} for the {case['dataset']} dataset. "
                "Determine the root cause of the failure using evidence from available tools. "
                "Investigate only this exact DAG run."
            )
            if engine == "afc":
                with redirect_stdout(raw_trace):
                    diagnosis = debug_pipeline(question, case["dataset"], run_id=run_id,
                                               enable_rag=rag_enabled, rag_events=rag_events,
                                               tool_events=observations)
                result.update(diagnosis_text=diagnosis)
                normalized = normalize_afc(diagnosis)
            elif engine == "manual":
                manual = agent.diagnose(question, case["dataset"], run_id, enable_rag=rag_enabled)
                result.update(manual)
                observations = manual.get("observations", [])
                if manual["status"] != "OK":
                    raise RuntimeError(manual.get("error", "Manual diagnosis failed"))
                normalized = normalize_manual(manual["diagnosis"])
            else:
                raise ValueError(f"Unknown engine {engine}")
            grade = grade_diagnosis(case, run_id, normalized, observations)
            result.update(status=grade["status"], passed=grade["passed"], grade=grade)
        except Exception as exc:
            result.update(status="ERROR", passed=None, error=result.get("error", f"{type(exc).__name__}: {exc}"))
        finally:
            last_finished = time.monotonic()
            result["diagnosis_elapsed_seconds"] = round(last_finished-start, 3)
        result["observations"] = observations
        if engine == "afc":
            result["agent_trace"] = raw_trace.getvalue()
            result["rag_events"] = rag_events
            result["retrieval"] = summarize_retrieval(result.get("diagnosis_text", ""), rag_events)
        else:
            result["retrieval"] = retrieval_from_manual(result)
        # Only executions observed on both engines are comparable. The SDK
        # doesn't expose its hidden generation attempts through this wrapper.
        result["comparison_metrics"] = {
            "tool_executions": len(observations),
            "tool_errors": sum(o.get("status") == "error" for o in observations),
            "model_attempts": result.get("metrics", {}).get("model_attempts"),
            "model_retries": result.get("metrics", {}).get("model_retries"),
            "repeated_tool_requests": result.get("metrics", {}).get("repeated_tool_requests"),
        }
        print(result.get("diagnosis_text", result.get("error", "")), flush=True)
        print(f"RESULT: {result['status']}", flush=True)
        return result

    return evaluate


def mean(values):
    values = [v for v in values if v is not None]
    return round(sum(values)/len(values), 4) if values else None


def engine_summary(results):
    summary = summarize_mode(results)
    graded = [r for r in results if r["status"] in ("PASS", "FAIL")]
    summary.update(
        completion_rate=round(len(graded)/len(results), 4) if results else None,
        pass_rate_all=round(summary["passed"]/len(results), 4) if results else None,
        root_cause_accuracy=mean([r["grade"]["root_cause_pass"] for r in graded]),
        runtime_log_support_rate=mean([r["grade"]["runtime_log_support"] for r in graded]),
        mean_detail_coverage=mean([r["grade"]["detail_coverage"] for r in graded]),
        format_complete_rate=mean([r["grade"]["format_complete"] for r in graded]),
        mean_tool_executions=mean([r["comparison_metrics"]["tool_executions"] for r in graded]),
        mean_model_attempts=mean([r["comparison_metrics"]["model_attempts"] for r in graded]),
    )
    return summary


def compare_paired(results):
    pairs = {}
    for r in results:
        key = (r["case"], r["dataset"], r["dag_run_id"])
        pairs.setdefault(key, {})[r["engine"]] = r
    paired, excluded = [], []
    outcomes = {"manual_improved": [], "manual_regressed": [], "both_pass": [], "both_fail": []}
    for (case, dataset, run_id), pair in pairs.items():
        label = {"case": case, "dataset": dataset, "dag_run_id": run_id}
        if not run_id or not all(e in pair and pair[e]["status"] in ("PASS", "FAIL") for e in ENGINES):
            excluded.append({**label, "statuses": {k: v["status"] for k, v in pair.items()}})
            continue
        afc, manual = pair["afc"], pair["manual"]
        paired.append(pair)
        a, m = afc["status"] == "PASS", manual["status"] == "PASS"
        outcomes["both_pass" if a and m else "both_fail" if not a and not m
                 else "manual_improved" if m else "manual_regressed"].append(label)
    stats = {}
    for engine in ENGINES:
        rows = [p[engine] for p in paired]
        stats[engine] = {
            "accuracy": mean([r["status"] == "PASS" for r in rows]),
            "mean_latency_seconds": mean([r["diagnosis_elapsed_seconds"] for r in rows]),
            "mean_tool_executions": mean([r["comparison_metrics"]["tool_executions"] for r in rows]),
            "mean_detail_coverage": mean([r["grade"]["detail_coverage"] for r in rows]),
        }
    return {"completed_pairs": len(paired), "excluded": excluded, **outcomes, "paired_metrics": stats}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=("both", *ENGINES), default="both")
    parser.add_argument("--case", action="append", help="Repeat to select multiple cases")
    parser.add_argument("--no-rag", action="store_true")
    parser.add_argument("--cooldown-seconds", type=float, default=65)
    parser.add_argument("--validate-only", action="store_true")
    parser.add_argument("--output", type=Path, default=ROOT / "evaluation" / "engine_comparison_results.json")
    args = parser.parse_args()
    if args.cooldown_seconds < 0:
        parser.error("Cooldown must be non-negative")
    cases = load_benchmark()
    print(f"Benchmark validation: PASS ({len(cases)} cases)")
    if args.case:
        unknown = set(args.case)-{c["name"] for c in cases}
        if unknown:
            parser.error(f"Unknown cases: {', '.join(sorted(unknown))}")
        cases = [c for c in cases if c["name"] in args.case]
    if args.validate_only:
        return
    engines = ENGINES if args.engine == "both" else (args.engine,)
    agent = ManualAgent() if "manual" in engines else None
    if agent is not None and agent.model != MODEL:
        raise RuntimeError("AFC and manual model configurations do not match")
    runner = make_evaluator(agent, not args.no_rag, args.cooldown_seconds)
    results = []
    for index, case in enumerate(cases):
        # Alternate first engine across cases to reduce systematic order effects.
        order = engines[::-1] if index % 2 else engines
        rows = run_case(case, order, evaluate_variant=runner)
        for row in rows:
            # Setup errors from the older reusable harness name the variant
            # "rag_mode"; normalize to the engine label in this benchmark.
            if "engine" not in row:
                row["engine"] = row["rag_mode"]
                row["rag_mode"] = "off" if args.no_rag else "on"
        results.extend(rows)
        output = {
            "model": MODEL, "rag_mode": "off" if args.no_rag else "on",
            "grader": "root cause groups AND exact-run failed-task log support; optional details separate",
            "planned_cases": len(cases), "finished_cases": index+1,
            "engine_order": "alternate across cases", "cooldown_seconds": args.cooldown_seconds,
            "summary": {e: engine_summary([r for r in results if r["engine"] == e]) for e in engines},
            "paired_comparison": compare_paired(results) if len(engines) == 2 else None,
            "results": results,
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        temp = args.output.with_suffix(args.output.suffix+".tmp")
        temp.write_text(json.dumps(output, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        temp.replace(args.output)
    print("\nSUMMARY\n"+json.dumps(output["summary"], indent=2))
    print("\nPAIRED COMPARISON\n"+json.dumps(output["paired_comparison"], indent=2))
    print(f"Results written to: {args.output}")


if __name__ == "__main__":
    main()
