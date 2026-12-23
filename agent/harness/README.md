# V3.3A — Persistent custom agent harness

This adds a third engine to the project. The V2 AFC engine and V3.1 manual
engine, including the V3.2 comparison benchmark, remain unchanged. The new
harness reuses the manual engine's Gemini client, retry/limit logic, tools,
structured diagnosis and citation validator, but owns durable execution state.

## Quick start

Run from the repository root in the existing virtual environment.
Use the same Airflow and Gemini environment variables as for the previous
manual engine. Airflow and Postgres must be reachable for real investigations.

```bash
python -m unittest discover -s tests -v
python agent/debug_agent_harness.py list
```

Open Airflow and copy the exact DAG run ID of a failed run for the dataset.
For example (replace the ID with a real run in your environment):

```bash
python agent/debug_agent_harness.py start payments --run-id 'YOUR_DAG_RUN_ID'
```

The program prints the session ID before its first model request. A transient
connection error after retry exhaustion, quota error, or Ctrl+C can pause the
session. Once the service is available again:

```bash
python agent/debug_agent_harness.py list
python agent/debug_agent_harness.py show SESSION_ID
python agent/debug_agent_harness.py resume SESSION_ID
```

The list/show commands do not call the API. A completed session is not rerun
when resumed. A terminal failure requires a new session. Keep the same input
CSV, dataset config, model and prompt when resuming. Historical logs can be
inspected, but current input CSV values and current database contents are not
necessarily the data that the historical DAG run observed. Do not run paired
evaluation or replace fixtures while testing a paused session.

Optional: use `--no-rag` or `--question TEXT` on start; use
`--max-model-attempts N` to configure the session budget.
Use `--db PATH` *before* start, resume, list or show to choose a different
database. Resume uses the original session's persisted budget. Results are
written as JSON in the database's directory unless `--output PATH` is given.

## Architecture

- state.py: explicit versioned state and complete Gemini Content serialization
  (including binary thought signatures and call IDs).
- session_store.py: SQLite transaction saves the latest state, revisioned
  checkpoint and newly appended trace events. Stale revision checks and a
  local per-session OS lock prevent concurrent writers.
- hooks.py: synchronous observer hooks for events; failures of observers
  are logged and do not give them policy authority.
- permission.py: fail-closed read-only allowlist, exact DAG run checks and
  RAG toggle. Proposed write capabilities return ASK but cannot execute.
- runtime.py: state machine; model investigation, pending tool batch,
  finalization and completion. Each committed tool result is persisted before
  proceeding. Resume starts at the last committed boundary.

Defaults: eight completed investigation rounds, up to 12 tool requests
admitted for execution, 30 generation attempts across all resumes, up to
three attempts per logical generation, existing 30-second SDK timeout,
12 generation requests per 65-second local process window (configurable
via GEMINI_GENERATION_RPM), one invalid-schema/provenance repair.
All original repeated-tool and provenance safeguards remain in effect.
The process-local rate limiter is not a distributed or persistent quota tracker.

## Scope and limits

- No new Python dependencies. The local session lock uses POSIX `fcntl`
  (macOS/Linux). This is not a distributed runtime.
- The model response or read-only tool that had not committed when the
  process stopped may be called again. Completed tool results are not
  replayed. Exactly-once external side effects are not guaranteed.
- The permission boundary still depends on the existing SQL read-only
  enforcement and configured database credentials. No remediation tools,
  approval executor or unrestricted shell are exposed.
- The input hash checks the current CSV for changes, not historical input
  identity. Airflow state, database contents, and KB contents are not
  immutable snapshots.
- Local database and JSON outputs may contain prompts, logs, SQL and tool
  data; they are ignored in Git by default under .agent_runtime/. Do not
  upload this directory. There is no encryption, retention/compaction or
  multi-user authentication in this version. Back up or delete local
  sessions only when they are not running.
- The SDK and tools are mocked in the new offline tests. Validate real
  Gemini round-trip behavior and environment connectivity locally.

## Tests

```bash
python -m unittest discover -s tests -p test_harness_runtime.py -v
```

Ten tests cover state serialization, SQLite atomicity, locking, permission
boundaries, retry exhaustion and resume, partial-batch interruption,
input change detection, global attempt budget persistence, finalization
repair and hook failure isolation.

# V3.3B — Advanced harness (default for new sessions)

The CLI now starts the advanced runtime by default. All existing 3.3A
sessions remain readable and resume with their original runtime, prompt
fingerprint, counters and settings. New snapshots use runtime 3.3b.1 and
schema version 2; do not downgrade the code against newly written snapshots.
No SQLite tables are dropped or migrated destructively. The library-level
HarnessAgent default remains the legacy runtime for compatibility; pass
advanced=True to start 3.3B programmatically, or --legacy to use 3.3A in CLI.

## New behavior

- **Context compaction** (context_manager.py): measure serialized UTF-8 bytes
  of the history. When it exceeds the configured cap, construct a new,
  single-user message from the original question and bounded deterministic
  evidence excerpts. Full original observations and signed tool exchanges
  are still archived. Never splice a signed call and orphaned response.
  The final evidence bundle is bounded separately; provenance checks see
  only evidence presented to that final model call. The cap is NOT a true
  Gemini token limit, not inclusive of system prompt/tool declarations or
  output tokens; no provider count-tokens API or second summarization model.
- **Task tracking** (task_tracker.py): derive a persistent, domain-specific
  checklist from actual tool data. Exact-run states and direct failed tasks
  are tracked, including log checks per failed task and observed attempt.
  Current CSV and RAG knowledge are not substitutes for run-specific logs.
- **Goal verification**: a tool-free model response is only a proposal to
  finish. The runtime checks the checklist, gives up to two additional
  opportunities to request missing tools (within all existing budgets),
  then reports structured insufficient_evidence if still incomplete.
  Success needs exact DAG success metadata. Failure requires directly failed
  task states and nonempty error-bearing logs for each directly failed task;
  upstream_failed is not a local task error. Final definitive diagnoses
  must cite the required runtime evidence groups. A schema/coverage repair
  is bounded to one retry; if validation still fails, the advanced engine
  can return insufficient_evidence rather than a speculative diagnosis.
- **Important:** this is an evidence coverage gate, not a semantic root
  cause verifier or a general natural-language task planner. A constrained
  or unusual incident may legitimately result in insufficient_evidence.
  Status OK means the session completed with a valid structured result,
  not that the incident was necessarily diagnosed.

## Quick verification

```bash
python -m unittest discover -s tests -v
python agent/debug_agent_harness.py list
python agent/debug_agent_harness.py start payments --run-id 'YOUR_REAL_FAILED_RUN_ID'
```

To exercise compaction even on a short incident, force it after the first
completed investigation round. The 4096-byte flag reduces the usual 24000
byte limit; forcing a fresh context can sometimes increase a tiny request's
size while still fitting the cap. Neither flag changes the raw audit archive.

```bash
python agent/debug_agent_harness.py start payments --run-id 'YOUR_REAL_FAILED_RUN_ID' \
  --context-budget-bytes 4096 --compact-after-rounds 1
```

Expect task_update, context_usage/context_compaction, goal_check,
and goal_result events and a final checklist with completed/pending/
not_applicable statuses. Check before_bytes/after_bytes and omitted counts
with show SESSION_ID. You can interrupt and resume as before. Session
configuration (including context budget and forced-compaction threshold)
is stored with the state; resume needs only the session ID. The original
session elapsed and request budgets are cumulative across resumes.

Default settings: 24000-byte serialized message/evidence budget, no forced
compaction threshold, two goal redirects, and the V3.3A execution limits
(8 investigation rounds, 12 admitted tool requests, 30 model attempts).

## Boundaries

Full archived messages and state snapshots still grow on disk; context
compaction reduces provider-visible context, not SQLite storage. Excerpts
may omit important details. Omitted evidence is reported, and the goal
gate does not prove causal semantics. The goal is the domain's default
incident investigation, not arbitrary custom-question satisfaction.
The new tests use actual Airflow wrapper data shapes but mocked network
services. A real Gemini/Airflow smoke test is still required.
