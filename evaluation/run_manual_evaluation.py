"""Evaluate the V3 manual engine using the existing controlled incident harness."""
import argparse
import json
from pathlib import Path

# run_evaluation puts the agent directory on sys.path and owns fixture setup,
# failure verification and restoration. Do not duplicate that logic.
from run_evaluation import ROOT, load_cases, run_case, evaluate_diagnosis, summarize_mode
from debug_agent_manual import ManualAgent


def make_evaluator(agent: ManualAgent):
    def evaluate_variant(case, dag_run_id, mode, setup_elapsed_seconds):
        question = (
            f"Investigate Airflow DAG run {dag_run_id} for the {case['dataset']} dataset. "
            "Determine the root cause of its failure using runtime evidence. "
            "Investigate only this exact DAG run."
        )
        result = agent.diagnose(question, case["dataset"], dag_run_id, enable_rag=(mode == "on"))
        result.update({
            "case": case["name"], "dag_run_id": dag_run_id, "rag_mode": mode,
            "setup_elapsed_seconds": round(setup_elapsed_seconds, 3),
            "diagnosis_elapsed_seconds": result["metrics"]["elapsed_seconds"],
        })
        if result["status"] == "OK":
            # Preserve V2 keyword groups but exclude general KB guidance from
            # the grading text: it may describe unrelated historical incidents.
            diagnosis = result["diagnosis"]
            grading_text = "\n".join([
                diagnosis["root_cause"],
                *(e["observation"] for e in diagnosis["runtime_evidence"]),
                *diagnosis["recommended_actions"],
            ])
            matched, groups = evaluate_diagnosis(grading_text, case["diagnosis_keyword_groups"])
            passed = matched and diagnosis["status"] == "diagnosed"
            result.update({"status": "PASS" if passed else "FAIL",
                           "passed": passed, "keyword_results": groups})
        else:
            result["passed"] = None
        # The inherited summary expects a retrieval subobject. Preserve the
        # key metrics using the observed search results (not model claims).
        searches = [o for o in result["observations"] if o["tool_name"] == "tool_search_knowledge"]
        success = [o for o in searches if o["status"] == "ok"
                   and isinstance(o.get("result"), dict) and o["result"].get("status") == "ok"]
        returned = sorted({c["chunk_id"] for o in success for c in o["result"].get("chunks", [])})
        cited = sorted({g["chunk_id"] for g in result.get("diagnosis", {}).get("knowledge_guidance", [])})
        result["retrieval"] = {
            "search_calls": len(searches), "successful_searches": len(success),
            "search_errors": sum(o["status"] == "error" for o in searches),
            "retrieved_chunk_ids": returned, "cited_chunk_ids": cited,
            "unretrieved_citation_ids": sorted(set(cited)-set(returned)),
        }
        print(result.get("diagnosis_text", result.get("error", "")), flush=True)
        print(f"RESULT: {result['status']}", flush=True)
        return result
    return evaluate_variant


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", action="append", help="Case name; repeat for several cases.")
    parser.add_argument("--no-rag", action="store_true")
    parser.add_argument("--output", type=Path, default=ROOT / "evaluation" / "manual_results.json")
    args = parser.parse_args()
    cases = load_cases()
    if args.case:
        unknown = set(args.case)-{case["name"] for case in cases}
        if unknown:
            parser.error(f"Unknown cases: {', '.join(sorted(unknown))}")
        cases = [case for case in cases if case["name"] in args.case]
    if not cases:
        parser.error("No cases selected.")
    mode = "off" if args.no_rag else "on"
    agent = ManualAgent()  # One shared generation limiter for all cases.
    evaluator = make_evaluator(agent)
    results = []
    for case in cases:
        results.extend(run_case(case, (mode,), evaluate_variant=evaluator))
        # Checkpoint each finished case, so a later interruption leaves results.
        output = {
            "model": agent.model, "engine": "manual", "rag_mode": mode,
            "planned_cases": len(cases), "completed_cases": len(results),
            "grader": "keyword groups on root cause/runtime evidence/actions plus diagnosed status",
            "summary": summarize_mode(results), "results": results,
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        temp = args.output.with_suffix(args.output.suffix+".tmp")
        temp.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
        temp.replace(args.output)
    print("\nSUMMARY\n"+json.dumps(output["summary"], indent=2))
    print(f"Result: {args.output}")


if __name__ == "__main__":
    main()
