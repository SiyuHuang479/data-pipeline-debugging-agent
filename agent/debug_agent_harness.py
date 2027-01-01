"""V3.3B CLI: persistent read-only investigation with context and goal controls."""
import argparse
import json
import os
import sys
from pathlib import Path

from harness.session_store import SessionStore

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / ".agent_runtime" / "agent_runtime.db"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    sub = parser.add_subparsers(dest="action", required=True)
    start = sub.add_parser("start", help="Investigate a specific DAG run")
    start.add_argument("dataset")
    start.add_argument("--run-id", required=True)
    start.add_argument("--session-id", help=argparse.SUPPRESS)
    start.add_argument("--question")
    start.add_argument("--no-rag", action="store_true")
    start.add_argument("--no-memory", action="store_true", help="Disable reviewed incident memory for this investigation")
    start.add_argument("--output", type=Path)
    start.add_argument("--max-model-attempts", type=int, default=30)
    start.add_argument("--context-budget-bytes", type=int, default=24000,
                       help="Serialized message/evidence budget, NOT a token limit")
    start.add_argument("--compact-after-rounds", type=int,
                       help="Optional force-compaction threshold for smoke testing")
    start.add_argument("--max-goal-redirects", type=int, default=2)
    start.add_argument("--legacy", action="store_true", help="Use V3.3A runtime for a new session")
    resume = sub.add_parser("resume", help="Resume a paused or interrupted session")
    resume.add_argument("session_id")
    resume.add_argument("--output", type=Path)
    sub.add_parser("list", help="List persisted sessions (offline)")
    show = sub.add_parser("show", help="Show session summary and events (offline)")
    show.add_argument("session_id")
    args = parser.parse_args()
    try:
        store = SessionStore(args.db)
        if args.action == "list":
            print(json.dumps(store.list_sessions(), indent=2))
            return
        if args.action == "show":
            state = store.load(args.session_id)
            print(json.dumps({"session_id": state.session_id, "status": state.status,
                              "phase": state.phase, "run_id": state.run_id,
                              "revision": state.revision, "diagnosis": state.diagnosis,
                              "runtime_version": state.runtime_version,
                              "task_plan": state.task_plan, "goal": state.goal_status,
                              "context": state.context_stats,
                              "goal_redirects": state.goal_redirects,
                              "error": state.error, "memory_enabled": state.memory_enabled,
                              "related_incidents": state.related_incidents, "memory_presented_ids": state.memory_presented_ids,
                              "events": store.events(state.session_id)},
                             indent=2, ensure_ascii=False))
            return
        # The API client is imported only for commands that need it.
        from harness.runtime import HarnessAgent
        from debug_agent_afc import build_debug_question
        if args.action == "start":
            agent = HarnessAgent(store=store, max_model_attempts=args.max_model_attempts,
                                 advanced=not args.legacy,
                                 context_budget_bytes=args.context_budget_bytes,
                                 compact_after_rounds=args.compact_after_rounds,
                                 max_goal_redirects=args.max_goal_redirects)
            question = build_debug_question(args.dataset, args.question, args.run_id)
            result = agent.start(question, args.dataset, args.run_id, enable_rag=not args.no_rag,
                                 session_id=args.session_id, enable_memory=not args.no_memory)
        else:
            state = store.load(args.session_id)
            agent = HarnessAgent(store=store, model=state.model)
            result = agent.resume(args.session_id)
        output = args.output or (args.db.parent / f"{result['session_id']}.json")
        output.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(output, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            os.fchmod(file.fileno(), 0o600)
            json.dump(result, file, indent=2, ensure_ascii=False)
        print(result.get("diagnosis_text", result.get("error", "")))
        if result.get("runtime_version"):
            print("Investigation checklist:")
            for task in result["task_plan"]:
                print(f"  [{task['status']}] {task['label']}")
        print(json.dumps(result["metrics"], indent=2))
        print(f"Status: {result['status']}\nSession: {result['session_id']}\nResult: {output}")
        if result["status"] == "PAUSED":
            print(f"Resume: python agent/debug_agent_harness.py --db {str(args.db)!r} resume {result['session_id']}")
        return 0 if result["status"] == "OK" else 1
    except Exception as exc:
        # CLI config/checkpoint errors are shown without dumping provider headers.
        print(f"Harness error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
