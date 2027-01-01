"""Human-approved, single-use repair plans for the two local demo DAGs.

The model never receives this client or an execution tool. The only allowed
mutation is creating a new DAG run. Existing runs, CSVs and SQL are not edited.
Both demo load tasks replace their target table, so approval explicitly covers
that effect. Unknown POST outcomes are reconciled via GET, never retried.
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import sqlite3
import uuid
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from harness.incident_memory import checked_diagnosis, MemoryConflict
from harness.session_store import SessionConflict

DEMO = {"orders": ("orders_debug_pipeline", "orders"),
        "payments": ("payments_debug_pipeline", "payments")}
TERMINAL = {"succeeded", "run_failed", "cancelled", "blocked", "expired"}
ACTIVE = {"dispatching", "submitted", "unknown"}
PLAN_TTL = timedelta(minutes=15)


class RemediationError(RuntimeError):
    pass


class RunNotFound(RemediationError):
    pass


def now():
    return datetime.now(timezone.utc)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class LocalAirflow:
    """Bounded Airflow v2 requests, no proxy/redirects for the write boundary."""
    @property
    def base(self):
        url = os.getenv("AIRFLOW_API_URL", "http://localhost:8080").rstrip("/")
        if url not in {"http://localhost:8080", "http://127.0.0.1:8080"}:
            raise RemediationError("Remediation requires the local demo Airflow on port 8080.")
        return url

    def request(self, path, *, token=None, body=None):
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = Request(self.base + path, headers=headers,
                          data=None if body is None else json.dumps(body).encode(),
                          method="GET" if body is None else "POST")
        try:
            with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=8) as response:
                result = json.loads(response.read().decode("utf-8"))
            if not isinstance(result, dict):
                raise RemediationError("Unexpected Airflow response.")
            return result
        except HTTPError as exc:
            if exc.code == 404:
                raise RunNotFound("Airflow resource not found.") from exc
            raise RemediationError(f"Airflow returned HTTP {exc.code}.") from exc
        except (OSError, ValueError) as exc:
            raise RemediationError(f"Airflow request failed ({type(exc).__name__}).") from exc

    def token(self):
        if os.getenv("AIRFLOW_TOKEN"):
            return os.environ["AIRFLOW_TOKEN"]
        username, password = os.getenv("AIRFLOW_USERNAME"), os.getenv("AIRFLOW_PASSWORD")
        if not username or not password:
            raise RemediationError("Airflow credentials are missing.")
        result = self.request("/auth/token", body={"username": username, "password": password})
        token = result.get("access_token")
        if not isinstance(token, str) or not token:
            raise RemediationError("No Airflow access token.")
        return token

    @staticmethod
    def path(dag, run=None):
        return "/api/v2/dags/" + quote(dag, safe="") + "/dagRuns" + (
            "/" + quote(run, safe="") if run is not None else "")

    def get_run(self, dag, run):
        result = self.request(self.path(dag, run), token=self.token())
        if result.get("dag_id") != dag or result.get("dag_run_id") != run:
            raise RemediationError("Airflow returned a different DAG or run.")
        return result

    def check_idle(self, dag):
        # Scan bounded complete pages instead of only the latest 25 runs.
        token = self.token()
        offset = 0
        seen = set()
        while offset < 1000:
            data = self.request(self.path(dag) + "?" + urlencode({
                "limit": 100, "offset": offset, "order_by": "dag_run_id"}), token=token)
            rows, total = data.get("dag_runs"), data.get("total_entries")
            if not isinstance(rows, list) or type(total) is not int or total < 0 or total > 1000:
                raise RemediationError("Cannot verify all demo DAG runs are idle.")
            for row in rows:
                if not isinstance(row, dict) or not isinstance(row.get("dag_run_id"), str):
                    raise RemediationError("Malformed Airflow run list.")
                rid = row["dag_run_id"]
                if row.get("dag_id") != dag or rid in seen:
                    raise RemediationError("Airflow run list changed during idle check.")
                seen.add(rid)
                if row.get("state") not in {"success", "failed"}:
                    raise RemediationError("A DAG run is queued, running or nonterminal. Wait before rerunning.")
            offset += len(rows)
            if offset == total:
                return
            if not rows or offset > total:
                break
        raise RemediationError("Cannot verify all demo DAG runs are idle.")

    def trigger(self, dag, run, logical_date):
        # Explicit deterministic ID makes an ambiguous response reconcilable.
        # No retry of POST under any circumstances.
        r = self.request(self.path(dag), token=self.token(),
                         body={"dag_run_id": run, "logical_date": logical_date})
        if r.get("dag_id") != dag or r.get("dag_run_id") != run:
            raise RemediationError("Airflow returned an unexpected run identity.")
        return r


def _digest(path):
    if not path.is_file():
        raise RemediationError("Expected demo file is missing.")
    h = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


class RemediationService:
    def __init__(self, store, root, *, airflow=None, validator=None, enabled=None):
        self.store = store
        self.root = Path(root).resolve()
        self.airflow = airflow if airflow is not None else LocalAirflow()
        self.validator = validator
        self._enabled = enabled
        with closing(store._connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS remediation_plans (
                    plan_id TEXT PRIMARY KEY, source_session_id TEXT NOT NULL REFERENCES sessions(session_id),
                    dataset TEXT NOT NULL, dag_id TEXT NOT NULL, source_run_id TEXT NOT NULL,
                    status TEXT NOT NULL, snapshot TEXT NOT NULL, updated_at TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS one_plan_per_source ON remediation_plans(dag_id, source_run_id)
                    WHERE status NOT IN ('cancelled','blocked','expired');
                CREATE UNIQUE INDEX IF NOT EXISTS one_active_remediation_per_dag ON remediation_plans(dag_id)
                    WHERE status IN ('dispatching','submitted','unknown');
                CREATE TABLE IF NOT EXISTS remediation_audit (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT, plan_id TEXT NOT NULL REFERENCES remediation_plans(plan_id),
                    event TEXT NOT NULL, created_at TEXT NOT NULL, detail TEXT NOT NULL
                );
            """)

    @property
    def enabled(self):
        return self._enabled if self._enabled is not None else os.getenv("ENABLE_LOCAL_REMEDIATION") == "1"

    def _require_enabled(self):
        if not self.enabled:
            raise RemediationError("Reruns are disabled. Set ENABLE_LOCAL_REMEDIATION=1 on the local demo backend.")
        return self.airflow.base

    def _files(self, dataset):
        if dataset not in DEMO:
            raise RemediationError("Only the orders and payments demo DAGs are allowlisted.")
        dag, table = DEMO[dataset]
        config_path = self.root / "configs" / (dataset + ".json")
        input_path = self.root / "data/input" / (dataset + ".csv")
        dag_path = self.root / "dags" / (dag + ".py")
        # No symlink escape, external input or arbitrary DAG override.
        for path in (config_path, input_path, dag_path):
            if path.resolve() != path or not path.is_file():
                raise RemediationError("The expected local demo config, CSV or DAG is missing or redirected.")
        config_hash = _digest(config_path)
        config = json.loads(config_path.read_text(encoding="utf-8"))
        if (config.get("name") != dataset or config.get("dag_id") != dag or
            config.get("input", {}).get("type") != "csv" or
            config.get("input", {}).get("path") != f"data/input/{dataset}.csv" or
            config.get("database", {}).get("type") != "postgresql" or
            config.get("database", {}).get("schema", "public") != "public" or
            config.get("database", {}).get("table") != table):
            raise RemediationError("Dataset config no longer matches the allowlisted demo DAG/input/table.")
        return config, input_path, {
            "config_sha256": config_hash, "input_sha256": _digest(input_path),
            "dag_sha256": _digest(dag_path),
        }

    def _preflight(self, state):
        base_url = self._require_enabled()
        try:
            diagnosis, _ = checked_diagnosis(state)
            config, path, digests = self._files(state.dataset)
            dag, table = DEMO[state.dataset]
            if self.airflow.get_run(dag, state.run_id).get("state") != "failed":
                raise RemediationError("The exact source DAG run must still be failed.")
            self.airflow.check_idle(dag)
            # Do not log or persist raw CSV examples from the validator.
            if self.validator is None:
                from contract_validator import validate_against_contract
                validator = validate_against_contract
            else:
                validator = self.validator
            result = validator(state.dataset)
            if result.get("valid") is not True:
                raise RemediationError("Current CSV violates its contract. Correct the input manually and validate again.")
            with path.open(newline="", encoding=config["input"].get("encoding", "utf-8")) as f:
                rows = csv.DictReader(f, delimiter=config["input"].get("delimiter", ","))
                if not next(rows, None):
                    raise RemediationError("Current CSV is empty; refusing to replace the target table.")
            if self._files(state.dataset)[2] != digests:
                raise RemediationError("Input/config/DAG changed during preflight. Try again.")
            return {"dataset": state.dataset, "dag_id": dag, "target_table": "public." + table,
                    "source_run_id": state.run_id, "source_session_id": state.session_id,
                    "session_revision": state.revision, "airflow_url": base_url,
                    "current_contract_valid": True, **digests,
                    "diagnosis_summary": diagnosis.root_cause[:1200],
                    "recommended_actions": [a[:500] for a in diagnosis.recommended_actions[:5]]}
        except RemediationError:
            raise
        except MemoryConflict as exc:
            raise RemediationError(str(exc)) from exc
        except Exception as exc:
            raise RemediationError(f"Preflight could not be completed ({type(exc).__name__}).") from exc

    def get(self, plan_id):
        with closing(self.store._connect()) as db:
            row = db.execute("SELECT snapshot FROM remediation_plans WHERE plan_id=?", (plan_id,)).fetchone()
            if row is None:
                raise KeyError("Plan not found.")
            p = json.loads(row[0])
            p["audit"] = [{"seq": seq, "event": event, "created_at": ts, "detail": detail}
                          for seq, event, ts, detail in db.execute(
                              "SELECT seq,event,created_at,detail FROM remediation_audit WHERE plan_id=? ORDER BY seq", (plan_id,))]
            return p

    def list(self, session_id=None):
        with closing(self.store._connect()) as db:
            rows = db.execute("SELECT plan_id FROM remediation_plans" +
                              (" WHERE source_session_id=?" if session_id else "") +
                              " ORDER BY updated_at DESC LIMIT 200", (session_id,) if session_id else ()).fetchall()
        return [self.get(row[0]) for row in rows]

    @staticmethod
    def _audit(db, pid, event, detail):
        db.execute("INSERT INTO remediation_audit(plan_id,event,created_at,detail) VALUES (?,?,?,?)",
                   (pid, event, now().isoformat(), detail))

    def create(self, state, *, operator_note):
        if not isinstance(operator_note, str) or not operator_note.strip() or len(operator_note.strip()) > 600:
            raise RemediationError("Describe the manual correction or reason a retry is safe.")
        p = self._preflight(state)
        pid = uuid.uuid4().hex
        ts = now()
        p.update(plan_id=pid, action="trigger_new_run", status="pending", operator_note=operator_note.strip(),
                 new_run_id="manual__remediation_" + pid, created_at=ts.isoformat(),
                 expires_at=(ts + PLAN_TTL).isoformat(), updated_at=ts.isoformat(),
                 airflow_state=None, message="Awaiting explicit human approval.",
                 impact="The demo DAG uses TRUNCATE + INSERT to replace the target table with the current CSV.",
                 confirmation="RERUN " + p["dag_id"])
        try:
            with closing(self.store._connect()) as db, db:
                db.execute("INSERT INTO remediation_plans VALUES (?,?,?,?,?,?,?,?)",
                           (pid, p["source_session_id"], p["dataset"], p["dag_id"], p["source_run_id"],
                            p["status"], json.dumps(p), p["updated_at"]))
                self._audit(db, pid, "plan_created", "Read-only preflight passed. No DAG was triggered.")
        except sqlite3.IntegrityError as exc:
            raise RemediationError("A plan already exists for this failed DAG run. Open Remediation history.") from exc
        return self.get(pid)

    def _transition(self, p, status, message, *, airflow_state=None, event=None):
        old = p["status"]
        updated = {k: v for k, v in p.items() if k != "audit"}
        updated.update(status=status, message=message, updated_at=now().isoformat())
        if airflow_state is not None:
            updated["airflow_state"] = airflow_state
        if status == "dispatching":
            updated["approved_at"] = updated["updated_at"]
        try:
            with closing(self.store._connect()) as db, db:
                cursor = db.execute("UPDATE remediation_plans SET status=?,snapshot=?,updated_at=? WHERE plan_id=? AND status=?",
                                    (status, json.dumps(updated), updated["updated_at"], p["plan_id"], old))
                if cursor.rowcount != 1:
                    raise RemediationError("Plan status changed. Refresh before continuing.")
                self._audit(db, p["plan_id"], event or status, message)
        except sqlite3.IntegrityError as exc:
            raise RemediationError("Another remediation is active or its outcome is unknown for this DAG.") from exc
        return self.get(p["plan_id"])

    def approve(self, pid, *, confirmation, replace_target):
        self._require_enabled()
        try:
            with self.store.lock(pid):
                p = self.get(pid)
                if p["status"] != "pending":
                    raise RemediationError("Only a pending plan can be approved; never reuse an approval.")
                if confirmation != p["confirmation"] or replace_target is not True:
                    raise RemediationError("Type the exact confirmation and acknowledge table replacement.")
                if now() >= datetime.fromisoformat(p["expires_at"]):
                    return self._transition(p, "expired", "Approval expired. Create a fresh plan.")
                state = self.store.load(p["source_session_id"])
                try:
                    current = self._preflight(state)
                except RemediationError as exc:
                    return self._transition(p, "blocked", str(exc))
                keys = ("dataset", "dag_id", "source_run_id", "source_session_id", "session_revision",
                        "config_sha256", "input_sha256", "dag_sha256", "airflow_url", "target_table")
                if any(current[k] != p[k] for k in keys):
                    return self._transition(p, "blocked", "Approved plan preview is stale. Create a new plan.")
                if now() >= datetime.fromisoformat(p["expires_at"]):
                    return self._transition(p, "expired", "Approval expired during revalidation.")
                # Commit human approval + dispatch intent BEFORE any POST.
                p = self._transition(p, "dispatching", "Local operator approved this exact run and target replacement.",
                                     event="approved_and_dispatching")
                try:
                    run = self.airflow.trigger(p["dag_id"], p["new_run_id"], p["approved_at"])
                except Exception:
                    # Even a timeout or interrupted response may have created
                    # the run. Never repeat the mutation; reconcile exact ID.
                    return self._transition(p, "unknown", "Trigger outcome unknown. Refresh exact run status; do not retry.")
                return self._record_run(p, run)
        except SessionConflict as exc:
            raise RemediationError("This plan is being processed. Refresh its status.") from exc

    def _record_run(self, p, run):
        state = run.get("state")
        values = {"success": ("succeeded", "Airflow confirmed the new DAG run succeeded."),
                  "failed": ("run_failed", "The new DAG run failed. Investigate it separately."),
                  "queued": ("submitted", "New DAG run queued."),
                  "running": ("submitted", "New DAG run running.")}
        status, message = values.get(state, ("unknown", "Airflow returned an unexpected run state. Refresh status."))
        if p["status"] == status and p.get("airflow_state") == state:
            return p
        return self._transition(p, status, message, airflow_state=state)

    def refresh(self, pid):
        # Read-only Airflow reconciliation; status/audit updates are local.
        try:
            with self.store.lock(pid):
                p = self.get(pid)
                if p["status"] not in ACTIVE:
                    if p["status"] == "pending" and now() >= datetime.fromisoformat(p["expires_at"]):
                        return self._transition(p, "expired", "Approval expired. Create a new plan.")
                    return p
                if self.airflow.base != p["airflow_url"]:
                    raise RemediationError("Airflow URL differs from the original approved plan.")
                try:
                    run = self.airflow.get_run(p["dag_id"], p["new_run_id"])
                except RunNotFound:
                    if p["status"] == "dispatching":
                        return self._transition(p, "unknown", "Dispatch was interrupted; exact run not yet found. No retry.")
                    raise RemediationError("Exact run not found yet. Outcome remains unchanged; do not trigger again.")
                return self._record_run(p, run)
        except SessionConflict:
            return self.get(pid)  # in-flight dispatch already owns the lock

    def cancel(self, pid):
        try:
            with self.store.lock(pid):
                p = self.get(pid)
                if p["status"] != "pending":
                    raise RemediationError("Only a pending plan can be cancelled.")
                return self._transition(p, "cancelled", "Operator rejected the proposed rerun. No DAG was triggered.")
        except SessionConflict as exc:
            raise RemediationError("Plan is being processed.") from exc
