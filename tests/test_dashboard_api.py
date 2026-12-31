"""Exercise the HTTP/SQLite boundary without live Airflow or Gemini."""
import json
import signal
import sys
import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))
from dashboard.api import create_app
from dashboard.catalog import AirflowCatalog
from dashboard.jobs import JobManager
from harness.session_store import SessionStore
from harness.state import AgentState


class FakeProcess:
    def __init__(self, *args, **kwargs):
        self.command = args[0]
        self.code = None
        self.signals = []

    def poll(self):
        return self.code

    def send_signal(self, sig):
        self.signals.append(sig)

    def wait(self, timeout=None):
        self.code = 0
        return self.code


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        (self.root / "configs").mkdir()
        (self.root / "configs/payments.json").write_text(json.dumps({
            "dag_id": "payments_pipeline", "input": {"type": "csv"}, "database": {"type": "postgres"}
        }))
        self.store = SessionStore(self.root / "runtime.db")
        self.catalog = AirflowCatalog(self.root)
        self.jobs = JobManager(self.root, self.store, popen=FakeProcess)
        self.client = TestClient(create_app(store=self.store, catalog=self.catalog, jobs=self.jobs, root=self.root))
        self.client.__enter__()

    def tearDown(self):
        self.client.__exit__(None, None, None)
        self.temp.cleanup()

    def seed(self, status="completed", session_id=None):
        s = AgentState(dataset="payments", run_id="manual__exact", question="Diagnose",
                       model="mock", rag_enabled=True, setup_fingerprint="setup",
                       input_fingerprint="input", max_steps=8, max_tool_requests=12,
                       max_model_attempts=30, status=status,
                       phase="done" if status == "completed" else "investigate",
                       **({"session_id": session_id} if session_id else {}))
        s.events = [{"kind":"session_start","elapsed_seconds":0},
                    {"kind":"tool_finish","name":"tool_get_task_logs","status":"ok","elapsed_seconds":1}]
        s.observations = [{"evidence_id":"E1","tool_name":"tool_get_task_logs","status":"ok",
                           "arguments":{"dag_run_id":"manual__exact"},"result":{"errors":[{"message":"Invalid timestamp"}]}},
                          {"evidence_id":"E2","tool_name":"tool_search_knowledge","status":"ok","arguments":{},
                           "result":{"chunks":[{"chunk_id":"chunk_a","title":"Timestamp","text":"Reference"}]}}]
        s.messages = [{"secret_prompt":"not exposed"}]
        self.store.save(s)
        return s

    def test_catalog_and_read_only_runs(self):
        self.assertEqual(self.client.get("/api/datasets").json()[0]["dataset"], "payments")
        self.catalog._token = lambda: "test"
        calls = []
        def request(path, **kwargs):
            calls.append(path)
            return {"dag_runs":[{"dag_run_id":"manual__exact","state":"failed","start_date":"2026-12-23T00:00:00Z"}]}
        self.catalog._request = request
        result = self.client.get("/api/runs?dataset=payments&limit=5").json()
        self.assertEqual(result["runs"][0]["run_id"], "manual__exact")
        self.assertIn("/api/v2/dags/payments_pipeline/dagRuns?", calls[0])
        self.assertIn("limit=5", calls[0])
        self.assertEqual(self.client.get("/api/runs?dataset=bad").status_code, 404)

    def test_legacy_snapshot_evidence_and_knowledge(self):
        state = self.seed()
        url = "/api/sessions/" + state.session_id
        result = self.client.get(url).json()
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["metrics"]["tool_executions"], 1)
        self.assertIsNone(result["metrics"]["context_compactions"])
        self.assertNotIn("messages", result)
        self.assertNotIn("result", result["observations"][0])
        self.assertEqual(result["knowledge"][0]["chunk_id"], "chunk_a")
        self.assertIn("Invalid timestamp", self.client.get(url + "/evidence/E1").text)
        self.assertEqual(self.client.get(url + "/evidence/E99").status_code, 404)
        self.assertEqual(self.client.get("/api/sessions").json()[0]["session_id"], state.session_id)

    def test_sse_replay_cursor_and_terminal_frame(self):
        state = self.seed()
        url = f"/api/sessions/{state.session_id}/events"
        response = self.client.get(url)
        self.assertIn("text/event-stream", response.headers["content-type"])
        self.assertIn("id: 1\nevent: trace", response.text)
        self.assertIn("id: 2\nevent: trace", response.text)
        self.assertIn("event: snapshot", response.text)
        self.assertIn("event: end", response.text)
        replay = self.client.get(url, headers={"Last-Event-ID":"1"}).text
        self.assertNotIn("id: 1\n", replay)
        self.assertIn("id: 2\n", replay)

    def test_start_pause_resume_and_single_worker(self):
        body = {"dataset":"payments","run_id":"manual__exact","question":"Inspect","enable_rag":False}
        response = self.client.post("/api/sessions", json=body)
        self.assertEqual(response.status_code, 202)
        sid = response.json()["session_id"]
        first = self.jobs.job(sid).process
        self.assertIn("--session-id="+sid, first.command)
        self.assertIn("--run-id=manual__exact", first.command)
        self.assertIn("--no-rag", first.command)
        url = "/api/sessions/" + sid
        self.assertEqual(self.client.get(url).json()["status"], "starting")
        self.assertEqual(self.client.post(url+"/pause").status_code, 409)
        self.assertEqual(self.client.post("/api/sessions", json=body).status_code, 409)
        state = self.seed("running", sid)
        self.assertTrue(self.client.get(url).json()["can_pause"])
        self.assertEqual(self.client.post(url+"/pause").status_code, 202)
        self.assertEqual(first.signals, [signal.SIGINT])
        self.assertTrue(self.client.get(url).json()["pause_requested"])
        state.status = "paused"
        self.store.save(state)
        first.code = 1
        self.assertTrue(self.client.get(url).json()["can_resume"])
        self.assertEqual(self.client.post(url+"/resume").status_code, 202)
        self.assertEqual(self.jobs.job(sid).process.command[-2:], ["resume",sid])

    def test_exited_worker_and_interrupted_checkpoint(self):
        sid = self.client.post("/api/sessions",json={"dataset":"payments","run_id":"r"}).json()["session_id"]
        self.jobs.job(sid).process.code = 1
        self.assertEqual(self.client.get("/api/sessions/"+sid).json()["status"], "failed")
        state = self.seed("running")
        url = "/api/sessions/"+state.session_id
        self.assertEqual(self.client.get(url).json()["status"], "interrupted")
        with self.store.lock(state.session_id):
            d = self.client.get(url).json()
            self.assertEqual(d["status"], "running")
            self.assertFalse(d["can_pause"])
        self.assertTrue(self.client.get(url).json()["can_resume"])

    def test_validation_and_local_write_guard(self):
        self.assertEqual(self.client.get("/api/sessions/not-an-id").status_code,404)
        body={"dataset":"payments","run_id":"r"}
        self.assertEqual(self.client.post("/api/sessions",json=body,headers={"Origin":"https://example.com"}).status_code,403)
        self.assertEqual(self.client.post("/api/sessions",json={**body,"dataset":"unknown"}).status_code,404)
        self.assertEqual(self.client.post("/api/sessions",json={**body,"run_id":" "}).status_code,422)
        self.assertEqual(self.client.get("/api/sessions",headers={"Host":"example.com"}).status_code,400)


if __name__ == "__main__":
    unittest.main()
