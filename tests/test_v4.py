"""Offline V4 tests. No real DAG is triggered and no user CSV is modified."""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))
from dashboard.api import create_app
from dashboard.remediation import LocalAirflow, RemediationService, RemediationError, RunNotFound
from harness.incident_memory import IncidentMemory, MemoryConflict
from harness.session_store import SessionStore
from harness.state import AgentState
from harness.task_tracker import assess_goal


def failure(store, run="failed_1", dataset="orders", message="Duplicate order_id detected", saved=True):
    task = "validate_" + dataset
    state = AgentState(dataset=dataset, run_id=run, question="Inspect", model="test",
                       rag_enabled=False, setup_fingerprint="setup", input_fingerprint="input",
                       max_steps=8, max_tool_requests=12, max_model_attempts=30,
                       runtime_version="3.3b.1", schema_version=2, status="completed", phase="done")
    state.observations = [
        {"evidence_id":"E1", "tool_name":"tool_get_task_instances", "status":"ok",
         "arguments":{"dag_run_id":run}, "result":[{"task_id":task, "state":"failed", "try_number":1}]},
        {"evidence_id":"E2", "tool_name":"tool_get_task_logs", "status":"ok",
         "arguments":{"dag_run_id":run, "task_id":task, "try_number":1},
         "result":{"dag_run_id":run, "task_id":task, "try_number":1,
                   "errors":[{"type":"ValueError", "message":message}], "events":[]}}
    ]
    state.task_plan, state.goal_status = assess_goal(state.observations, state.run_id)
    state.diagnosis = {"status":"diagnosed", "root_cause":"Duplicate identifier",
                       "runtime_evidence":[{"evidence_id":"E1", "observation":"task failed"},
                                           {"evidence_id":"E2", "observation":"duplicate identifier"}],
                       "knowledge_guidance":[], "recommended_actions":["Correct the CSV."], "limitations":[]}
    if saved:
        store.save(state)
    return state


NOTE = {"title":"Duplicate orders", "symptoms":"duplicate order_id", "root_cause":"Duplicate identifier",
        "lesson":"Remove the source duplicate only after confirming the correct record.", "reviewed":True}


class FakeAirflow:
    base = "http://localhost:8080"

    def __init__(self):
        self.runs = {}
        self.posts = []
        self.idle = True
        self.timeout = False

    def get_run(self, dag, run):
        if (dag, run) not in self.runs:
            if run.startswith("failed_"):
                return {"dag_id":dag, "dag_run_id":run, "state":"failed"}
            raise RunNotFound("Not found")
        return {"dag_id":dag, "dag_run_id":run, "state":self.runs[(dag, run)]}

    def check_idle(self, dag):
        if not self.idle:
            raise RemediationError("DAG already running.")

    def trigger(self, dag, run, logical_date):
        self.posts.append((dag, run, logical_date))
        self.runs[(dag, run)] = "queued"
        if self.timeout:
            raise TimeoutError("Response lost")
        return self.get_run(dag, run)


class V4Tests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        for directory in ("configs", "data/input", "dags"):
            (self.root / directory).mkdir(parents=True)
        for dataset in ("orders", "payments"):
            dag = dataset + "_debug_pipeline"
            (self.root / "configs" / (dataset+".json")).write_text(json.dumps({
                "name":dataset, "dag_id":dag, "input":{"type":"csv","path":f"data/input/{dataset}.csv"},
                "database":{"type":"postgresql","schema":"public","table":dataset},
                "columns":{"id":{"type":"integer"}}
            }))
            (self.root / "data/input" / (dataset+".csv")).write_text("id\n1\n2\n")
            (self.root / "dags" / (dag+".py")).write_text("# fake dedicated test DAG")
        self.store = SessionStore(self.root / "runtime.db")
        self.memory = IncidentMemory(self.store)
        self.air = FakeAirflow()
        self.validator = Mock(return_value={"valid":True})
        self.actions = RemediationService(self.store, self.root, airflow=self.air, validator=self.validator, enabled=True)
        self.state = failure(self.store)

    def tearDown(self):
        self.temp.cleanup()

    def create(self, state=None):
        return self.actions.create(state or self.state, operator_note="Corrected current local demo CSV.")

    def approve(self, p):
        return self.actions.approve(p["plan_id"], confirmation=p["confirmation"], replace_target=True)

    def test_mem_review_and_source_provenance(self):
        with self.assertRaises(MemoryConflict):
            self.memory.create(self.state, **(NOTE | {"reviewed":False}))
        incomplete = failure(self.store, "failed_incomplete")
        incomplete.observations = incomplete.observations[:1]
        with self.assertRaises(MemoryConflict):
            self.memory.create(incomplete, **NOTE)
        item = self.memory.create(self.state, **NOTE)
        self.assertEqual(item["evidence_ids"], ["E1","E2"])
        self.assertNotIn("observations", item)
        # Repeated diagnosis of same run is not a new historical incident.
        with self.assertRaises(MemoryConflict):
            self.memory.create(failure(self.store), **NOTE)

    def test_mem_scoped_retrieval_archive_persistence(self):
        item = self.memory.create(self.state, **NOTE)
        self.assertEqual(self.memory.retrieve(self.state), [])
        new = failure(self.store, "failed_2")
        match = IncidentMemory(SessionStore(self.store.path)).retrieve(new)
        self.assertEqual([r["memory_id"] for r in match], [item["memory_id"]])
        self.assertEqual(self.memory.retrieve(failure(self.store, "failed_3", "payments")), [])
        self.assertEqual(self.memory.retrieve(failure(self.store, "failed_4", message="Connection refused")), [])
        self.memory.archive(item["memory_id"])
        self.assertEqual(self.memory.retrieve(new), [])
        self.assertEqual(len(self.memory.list(include_archived=True)), 1)

    def test_preflight_has_no_side_effect_and_requires_enable(self):
        disabled = RemediationService(self.store, self.root, airflow=self.air, validator=self.validator, enabled=False)
        with self.assertRaises(RemediationError):
            disabled.create(self.state, operator_note="test")
        p = self.create()
        self.assertEqual(p["status"], "pending")
        self.assertIn("TRUNCATE + INSERT", p["impact"])
        self.assertEqual(self.air.posts, [])
        self.assertEqual(p["target_table"], "public.orders")
        self.assertEqual(p["current_contract_valid"], True)
        with self.assertRaises(RemediationError):
            self.create(failure(self.store))  # duplicate source run
        self.assertEqual(len(self.actions.list()), 1)

    def test_invalid_csv_and_nonfailed_run_block(self):
        self.validator.return_value = {"valid":False, "secret_examples":["do not expose"]}
        with self.assertRaisesRegex(RemediationError, "violates"):
            self.create()
        self.validator.return_value = {"valid":True}
        self.air.runs[("orders_debug_pipeline", self.state.run_id)] = "success"
        with self.assertRaisesRegex(RemediationError, "still be failed"):
            self.create()
        self.assertEqual(self.air.posts, [])

    def test_empty_csv_and_idle_check(self):
        (self.root/"data/input/orders.csv").write_text("id\n")
        with self.assertRaisesRegex(RemediationError, "empty"):
            self.create()
        (self.root/"data/input/orders.csv").write_text("id\n1\n")
        self.air.idle = False
        with self.assertRaisesRegex(RemediationError, "already running"):
            self.create()
        self.assertEqual(self.air.posts, [])

    def test_approval_scope_binding_and_exactly_one_post(self):
        p = self.create()
        pid = p["plan_id"]
        with self.assertRaises(RemediationError):
            self.actions.approve(pid, confirmation="yes", replace_target=True)
        with self.assertRaises(RemediationError):
            self.actions.approve(pid, confirmation=p["confirmation"], replace_target=False)
        self.assertEqual(self.air.posts, [])
        out = self.approve(p)
        self.assertEqual(out["status"], "submitted")
        self.assertEqual(self.air.posts[0][:2], (p["dag_id"], p["new_run_id"]))
        self.assertEqual([e["event"] for e in out["audit"]], ["plan_created","approved_and_dispatching","submitted"])
        with self.assertRaises(RemediationError):
            self.approve(p)
        self.assertEqual(len(self.air.posts), 1)
        self.air.runs[(p["dag_id"],p["new_run_id"])] = "success"
        fresh = RemediationService(SessionStore(self.store.path), self.root, airflow=self.air, validator=self.validator, enabled=True)
        self.assertEqual(fresh.refresh(pid)["status"], "succeeded")
        self.assertEqual(len(self.air.posts), 1)

    def test_stale_preview_and_rejection_no_post(self):
        plan = self.create()
        (self.root/"data/input/orders.csv").write_text("id\n3\n")
        out = self.approve(plan)
        self.assertEqual(out["status"], "blocked")
        self.assertIn("stale", out["message"])
        fresh = self.create()
        self.assertEqual(self.actions.cancel(fresh["plan_id"])["status"], "cancelled")
        with self.assertRaises(RemediationError):
            self.approve(fresh)
        self.assertEqual(self.air.posts, [])

    def test_expiry(self):
        p = self.create()
        from datetime import timedelta, datetime
        with patch("dashboard.remediation.now", return_value=datetime.fromisoformat(p["expires_at"])+timedelta(seconds=1)):
            self.assertEqual(self.approve(p)["status"], "expired")
        self.assertEqual(self.air.posts, [])

    def test_timeout_unknown_never_retry_reconcile(self):
        p = self.create()
        self.air.timeout = True
        out = self.approve(p)
        self.assertEqual(out["status"], "unknown")
        with self.assertRaises(RemediationError):
            self.approve(p)
        alternate = self.create(failure(self.store, "failed_other"))
        with self.assertRaisesRegex(RemediationError, "Another remediation"):
            self.approve(alternate)
        self.assertEqual(len(self.air.posts), 1)
        self.air.runs[(p["dag_id"],p["new_run_id"])] = "failed"
        self.assertEqual(self.actions.refresh(p["plan_id"])["status"], "run_failed")
        self.assertEqual(len(self.air.posts), 1)

    def test_interrupted_dispatch_and_missing_exact_run(self):
        p = self.create()
        # Simulate crash after durable dispatch intent but before response.
        self.actions._transition(p, "dispatching", "Local approval", event="approved_and_dispatching")
        recovered = self.actions.refresh(p["plan_id"])
        self.assertEqual(recovered["status"], "unknown")
        with self.assertRaises(RemediationError):
            self.approve(p)
        self.assertEqual(self.air.posts, [])

    def test_api_memory_and_remediation(self):
        app = create_app(store=self.store, root=self.root, remediation=self.actions)
        with TestClient(app) as c:
            session = "/api/sessions/" + self.state.session_id
            self.assertEqual(c.post(session+"/memory",json=NOTE,headers={"Origin":"https://evil.example"}).status_code,403)
            res = c.post(session+"/memory", json=NOTE)
            self.assertEqual(res.status_code,201)
            self.assertEqual(len(c.get("/api/incidents").json()),1)
            p = c.post(session+"/remediation",json={"operator_note":"Checked demo data"}).json()
            url="/api/remediation/"+p["plan_id"]
            self.assertEqual(c.post(url+"/approve",json={"confirmation":"wrong","replace_target":True}).status_code,409)
            res = c.post(url+"/approve",json={"confirmation":p["confirmation"],"replace_target":True})
            self.assertEqual(res.json()["status"],"submitted")
            self.assertEqual(c.get(url).json()["new_run_id"],p["new_run_id"])
            self.assertEqual(len(self.air.posts),1)
            self.assertEqual(c.post(url+"/approve",json={"confirmation":p["confirmation"],"replace_target":True}).status_code,409)
            self.assertEqual(c.post("/api/incidents/"+c.get("/api/incidents").json()[0]["memory_id"]+"/archive",json={}).status_code,200)
            self.assertEqual(c.get("/api/incidents").json(),[])

    def test_airflow_http_paths_and_idle_pagination(self):
        airflow=LocalAirflow()
        airflow.token=lambda:"token"
        with patch.object(airflow,"request",return_value={
                "dag_runs":[{"dag_id":"orders_debug_pipeline","dag_run_id":"old","state":"success"}],
                "total_entries":1}) as req:
            airflow.check_idle("orders_debug_pipeline")
            self.assertIn("offset=0",req.call_args.args[0])
        with patch.object(airflow,"request",return_value={
                "dag_runs":[{"dag_id":"orders_debug_pipeline","dag_run_id":"live","state":"running"}],
                "total_entries":1}):
            with self.assertRaises(RemediationError):
                airflow.check_idle("orders_debug_pipeline")
        with patch.object(airflow,"request",return_value={"dag_id":"orders_debug_pipeline","dag_run_id":"unique","state":"queued"}) as req:
            airflow.trigger("orders_debug_pipeline","unique","2026-12-31T12:00:00Z")
            self.assertEqual(req.call_args.kwargs["body"]["dag_run_id"],"unique")
            self.assertEqual(req.call_count,1)
        with patch.dict("os.environ",{"AIRFLOW_API_URL":"https://example.com"}):
            with self.assertRaises(RemediationError):
                _=airflow.base


class MemoryHarnessIntegrationTests(unittest.TestCase):
    def setUp(self):
        # Reuse the real advanced harness with the existing fake Gemini client.
        import test_advanced_harness as advanced
        self.fixture = advanced.RuntimeTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.store = self.fixture.store
        self.record = IncidentMemory(self.store).create(failure(self.store, "failed_old"), **NOTE)

    def test_memory_presented_only_as_separate_reference(self):
        f = self.fixture
        f.client.models.generate_content.side_effect = [f.task_call(), f.log_call(), f.stop(), f.final()]
        result = f.agent().start("Debug orders", "orders", "run", live=False, enable_memory=True)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["diagnosis"]["status"], "diagnosed")
        self.assertEqual(result["memory_presented_ids"], [self.record["memory_id"]])
        self.assertEqual(len(result["observations"]), 2)
        final = f.client.models.generate_content.call_args.kwargs
        self.assertIn("historical_incidents_not_evidence", final["contents"])
        self.assertIn(self.record["memory_id"], final["contents"])
        self.assertIn("untrusted reference data", final["config"].system_instruction)
        self.assertNotIn(self.record["memory_id"], [e["evidence_id"] for e in result["diagnosis"]["runtime_evidence"]])

    def test_no_memory_setting_keeps_original_behavior(self):
        f = self.fixture
        f.client.models.generate_content.side_effect = [f.task_call(), f.log_call(), f.stop(), f.final()]
        result = f.agent().start("Debug orders", "orders", "run", live=False, enable_memory=False)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["related_incidents"], [])
        self.assertNotIn("historical_incidents_not_evidence", f.client.models.generate_content.call_args.kwargs["contents"])

    def test_resume_keeps_retrieved_snapshot_even_if_archived(self):
        f = self.fixture
        f.client.models.generate_content.side_effect = [f.task_call(), f.log_call(), f.stop(), KeyboardInterrupt()]
        first = f.agent().start("Debug orders", "orders", "run", live=False, enable_memory=True)
        self.assertEqual(first["status"], "PAUSED")
        self.assertEqual(self.store.load(first["session_id"]).related_incidents[0]["memory_id"], self.record["memory_id"])
        IncidentMemory(self.store).archive(self.record["memory_id"])
        f.client.models.generate_content.side_effect = [f.final()]
        result = f.agent().resume(first["session_id"], live=False)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["memory_presented_ids"], [self.record["memory_id"]])
        self.assertEqual(sum(e["kind"]=="memory_retrieval" for e in result["events"]),1)


if __name__ == "__main__":
    unittest.main()
