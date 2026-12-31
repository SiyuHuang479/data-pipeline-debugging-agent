# V3.4 — Local Pipeline Debugger UI

This is an actual React + TypeScript frontend, FastAPI backend and Server-Sent
Events bridge running the original V3.3B custom agent harness. It does not
replace or reimplement the agent loop. No mocked runtime data is used in the UI.

## Install and run (macOS / Linux)

From the repository root, after applying the ZIP on top of V3.3B:

```bash
source .venv/bin/activate
uv pip install -r requirements-ui.txt
python -m unittest discover -s tests -v
```

Keep the same Python environment and packages as the CLI. Node.js 20.19+ or
22.12+ is recommended for frontend development. Use `node --version` and
`npm --version` to check. Run the backend in terminal 1:

```bash
source .venv/bin/activate
set -a
source .env
set +a
export AIRFLOW_API_URL=http://localhost:8080
export AIRFLOW_USERNAME="${AIRFLOW_USERNAME:-${_AIRFLOW_WWW_USER_USERNAME:-airflow}}"
export AIRFLOW_PASSWORD="${AIRFLOW_PASSWORD:-${_AIRFLOW_WWW_USER_PASSWORD:-airflow}}"
export no_proxy=localhost,127.0.0.1
export NO_PROXY="$no_proxy"
docker compose up -d
python -m uvicorn dashboard.api:app --host 127.0.0.1 --port 8000
```

If a working HTTP proxy is needed for Gemini, export it **before** starting
the backend so child processes inherit it. Use the same working network
configuration as the CLI and avoid a SOCKS proxy unless socks dependencies
are installed. Keep localhost in NO_PROXY. Existing history remains readable
even if Airflow/Gemini is unavailable.

Terminal 2, from the same repo root:

```bash
cd frontend
npm ci
npm run dev
```

Open http://localhost:5173. Vite proxies /api to the backend; browser calls are
same-origin. API docs are at http://127.0.0.1:8000/docs.

If you only want a local built app:

```bash
cd frontend
npm ci
npm run build
cd ..
python -m uvicorn dashboard.api:app --host 127.0.0.1 --port 8000
```

The server mounts the built frontend if frontend/dist/index.html exists
at startup. Open http://127.0.0.1:8000. Do not run multiple Uvicorn workers
or use --reload for this local process manager. Stop the existing server
before restarting it.

## Smoke test

1. Open Session history; your existing V3.3A and V3.3B SQLite sessions should
   be visible without re-running a pipeline. Open a completed payments run.
2. Inspect diagnosis, click a runtime evidence citation, inspect the raw
   tool result, and click a knowledge reference. Compare the checklist and
   metrics with the CLI's JSON report.
3. Open Overview; verify recent DAG run IDs actually match your Airflow UI.
   Partial Airflow errors are displayed separately. Run counts reflect only
   the fetched latest 25 runs per dataset (not all historical runs).
4. Choose a failed historical run and start an investigation. Watch committed
   timeline events appear. Refresh the tab, re-open the session, and verify
   events replay without duplicating rows.
5. While an investigation is active, click Pause (only available after the
   first persisted checkpoint); wait for Paused, then Resume. Browser close
   or navigating away does not pause the worker. A previously completed
   session cannot be resumed; use Investigate again.
6. Verify `python agent/debug_agent_harness.py list` displays the same
   session IDs. New investigations are saved in the existing database.
   Resuming retains the original input/config fingerprint checks.

## Design and boundaries

- Overview: real dataset config discovery and bounded read-only Airflow 3
  DAG run browsing. A manually entered exact run ID also works.
- Investigations: split UI with deterministic checklist and event timeline,
  structured diagnosis / evidence / knowledge tabs, plus pause/resume.
- Session history: existing checkpoints, searchable/filterable, no fake
  sessions. Legacy sessions lack V3.3B checklist and compaction metrics.
- React state is a presentation projection, not the authoritative agent state.
- A local child process invokes the existing Python CLI with a reserved UUID;
  the existing per-session POSIX lock, budgets and permission checks remain.
  One dashboard-started investigation at a time. The dashboard cannot signal
  a CLI-owned process. Do not run parallel CLI investigations against the
  same API quota.
- The SQLite transaction stores state and events before the UI sees them.
  SSE polls the local journal every 400 ms and emits monotonic event IDs,
  snapshots on revision/status changes, heartbeat and a terminal event.
  EventSource reconnects with Last-Event-ID; full reload replays the journal.
  This is event streaming, not Gemini token streaming.
- Errors before the first checkpoint appear as failed while the server is
  running; private worker logs are in .agent_runtime/web_logs. Since there
  is no persisted agent checkpoint yet, they cannot be resumed and the
  temporary status entry does not survive server restart.
- On graceful backend shutdown, the worker is signaled to checkpoint/pause.
  Hard-killed processes may leave a running snapshot, surfaced as interrupted
  if its lock is no longer held. Resume still verifies the original inputs.
- Local-only demo. Bind to 127.0.0.1, not 0.0.0.0. There is no authentication,
  role-based access or multi-user concurrency. Do not publish this service:
  evidence can contain sensitive logs or CSV values. No secrets are sent as
  frontend environment variables. No Airflow mutation endpoints, arbitrary
  shell commands, remediation, memory or multi-agent orchestration.
- Do not commit .env, .agent_runtime/, frontend/node_modules/, frontend/dist/
  or ZIP build bundles. Commit frontend/package-lock.json for reproducibility.

## API contract

| Method | Path | Purpose |
|---|---|---|
| GET | /api/datasets | Configured datasets |
| GET | /api/runs?dataset=payments&limit=25 | Recent DAG runs and per-dataset errors |
| GET | /api/sessions | Persisted sessions and active startup jobs |
| POST | /api/sessions | Select dataset, exact run_id, optional question, enable_rag |
| GET | /api/sessions/{id} | Snapshot, summary, metrics, citations |
| GET | /api/sessions/{id}/evidence/{eid} | Original stored tool observation |
| GET | /api/sessions/{id}/events | SSE: trace (id=seq), snapshot, end |
| POST | /api/sessions/{id}/pause | Request SIGINT for dashboard-owned worker |
| POST | /api/sessions/{id}/resume | Resume persisted paused/interrupted session |

Tests simulate Airflow results and worker lifecycle; live credentials and
container services must be checked on the developer's machine.
