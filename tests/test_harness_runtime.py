"""Offline recovery, permission, and persistence tests (no Gemini or Airflow)."""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sys
import tempfile
import types as pytypes
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from pydantic import BaseModel

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))
from agent_reliability import ModelRequester, RequestLimiter, Trace
from harness.hooks import HookRegistry
from harness.permission import PermissionManager, PermissionDecision, PermissionedExecutor
from harness.session_store import SessionStore, SessionConflict
from harness.state import AgentState, dump_content, load_content, pack, unpack


class Call(BaseModel):
    name: str
    args: dict
    id: str | None = None


class FunctionResponse(BaseModel):
    name: str
    response: dict
    id: str | None = None


class Part(BaseModel):
    text: str | None = None
    function_call: Call | None = None
    function_response: FunctionResponse | None = None
    thought_signature: bytes | None = None

    @classmethod
    def from_text(cls, *, text):
        return cls(text=text)


class Content(BaseModel):
    role: str
    parts: list[Part]

    def model_post_init(self, _):
        if self.role not in {"user", "model"}:
            raise ValueError("Invalid Gemini role")


def obj(**kw):
    return pytypes.SimpleNamespace(**kw)


def response(*parts, text=None):
    return obj(candidates=[obj(content=Content(role="model", parts=list(parts)))], text=text)


def call(name="tool_get_task_logs", call_id="call-1", **args):
    return Part(function_call=Call(name=name, args=args, id=call_id),
                thought_signature=b"\xff\x00\x80")


class ConnectError(Exception):
    pass


class StateStoreTests(unittest.TestCase):
    def make_state(self):
        return AgentState(dataset="orders", run_id="run", question="Debug", model="gemini",
                          rag_enabled=True, setup_fingerprint="config", input_fingerprint="csv",
                          max_steps=8, max_tool_requests=12, max_model_attempts=30)

    def test_lossless_content_and_reserved_keys(self):
        original = Content(role="model", parts=[call(dag_run_id="run")])
        self.assertEqual(load_content(dump_content(original), Content), original)
        data = {"__harness_bytes__": "not-a-byte-marker", "x": b"\xff"}
        self.assertEqual(unpack(pack(data)), data)

    def test_atomic_revision_events_and_stale_writer(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "db.sqlite"
            store = SessionStore(path)
            s = self.make_state()
            store.save(s)
            stale = store.load(s.session_id)
            s.events.append({"kind": "test", "elapsed_seconds": 0.1})
            store.save(s)
            reopened = SessionStore(path)
            self.assertEqual(reopened.load(s.session_id).revision, 2)
            self.assertEqual(reopened.events(s.session_id), [{"seq": 1, **s.events[0]}])
            self.assertEqual(reopened.events(s.session_id, after=1), [])
            with self.assertRaises(SessionConflict):
                reopened.save(stale)

    def test_exclusive_lock(self):
        with tempfile.TemporaryDirectory() as temp:
            store = SessionStore(Path(temp) / "db.sqlite")
            s = self.make_state()
            with store.lock(s.session_id):
                with self.assertRaises(SessionConflict):
                    with store.lock(s.session_id):
                        pass
            with store.lock(s.session_id):
                pass

    def test_permission_rejects_unknown_mutation_and_wrong_run(self):
        policy = PermissionManager("run", False)
        self.assertEqual(policy.decide("tool_trigger_pipeline", {}), PermissionDecision.ASK)
        self.assertEqual(policy.decide("tool_search_knowledge", {}), PermissionDecision.DENY)
        self.assertEqual(policy.decide("tool_get_task_logs", {"dag_run_id": "wrong"}), PermissionDecision.DENY)
        actual = Mock(return_value={"message": "example"})
        def tool_get_task_logs(dag_run_id: str):
            return actual(dag_run_id)
        def tool_trigger_pipeline():
            self.fail("Mutation must never be executed")
        executor = PermissionedExecutor([tool_get_task_logs, tool_trigger_pipeline], Trace(live=False), 12, policy)
        self.assertEqual(executor.execute("tool_get_task_logs", {"dag_run_id": "wrong"})["status"], "error")
        self.assertEqual(executor.execute("tool_trigger_pipeline", {})["status"], "error")
        self.assertEqual(executor.execute("tool_get_task_logs", {"dag_run_id": "run"})["status"], "ok")
        actual.assert_called_once_with("run")
        self.assertEqual(executor.requests, 3)


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db_path = Path(self.temp.name) / "state.db"
        self.store = SessionStore(self.db_path)
        self.csv = Path(self.temp.name) / "orders.csv"
        self.csv.write_text("order_id\n1001\n")

        sdk = pytypes.ModuleType("google.genai")
        sdk.types = obj(Content=Content, Part=Part, FunctionResponse=FunctionResponse,
                        GenerateContentConfig=obj, AutomaticFunctionCallingConfig=obj)
        google = pytypes.ModuleType("google")
        google.genai = sdk
        afc = pytypes.ModuleType("debug_agent_afc")
        afc.MODEL = "mock-model"
        afc.load_dataset_config = Mock(return_value={"input": {"path": str(self.csv)}})
        afc.validate_supported_environment = Mock()
        afc.build_system_prompt = Mock(return_value="Base.")
        afc.build_debug_question = Mock()
        self.logs = Mock(return_value={"message": "duplicate order_id values"})
        self.instances = Mock(return_value=[{"task_id": "validate_orders", "state": "failed"}])
        def tool_get_task_logs(dag_run_id: str):
            return self.logs(dag_run_id)
        def tool_get_task_instances(dag_run_id: str):
            return self.instances(dag_run_id)
        afc.build_tools = Mock(return_value=[tool_get_task_logs, tool_get_task_instances])
        # Load the actual ManualAgent with this provider mock, then actual harness.
        manual_spec = importlib.util.spec_from_file_location("debug_agent_manual", ROOT / "agent/debug_agent_manual.py")
        manual = importlib.util.module_from_spec(manual_spec)
        with patch.dict(sys.modules, {"google": google, "google.genai": sdk, "debug_agent_afc": afc}):
            manual_spec.loader.exec_module(manual)
            runtime_spec = importlib.util.spec_from_file_location("harness.runtime", ROOT / "agent/harness/runtime.py")
            self.runtime = importlib.util.module_from_spec(runtime_spec)
            with patch.dict(sys.modules, {"debug_agent_manual": manual}):
                runtime_spec.loader.exec_module(self.runtime)
        self.client = obj(models=obj(generate_content=Mock()))
        self.data = {"status": "diagnosed", "root_cause": "Duplicate order_id",
                     "runtime_evidence": [{"evidence_id": "E1", "observation": "Duplicate values"}],
                     "knowledge_guidance": [], "recommended_actions": ["Inspect input"], "limitations": []}

    def agent(self, store=None, **kw):
        return self.runtime.HarnessAgent(store=store or self.store, client=self.client,
            requester=ModelRequester(RequestLimiter(100), sleep=lambda _: None), **kw)

    def run_start(self, agent=None):
        with contextlib.redirect_stdout(io.StringIO()):
            return (agent or self.agent()).start("Debug", "orders", "run", live=False)

    def test_resume_after_model_error_preserves_context_and_caches(self):
        self.client.models.generate_content.side_effect = [
            response(call(dag_run_id="run")), *[ConnectError("TLS")] * 3]
        first = self.run_start()
        self.assertEqual(first["status"], "PAUSED")
        state = self.store.load(first["session_id"])
        self.assertEqual(state.phase, "investigate")
        self.assertEqual(state.completed_rounds, 1)
        self.assertEqual(state.model_attempts, 4)
        self.assertEqual(state.tool_requests, 1)
        self.logs.assert_called_once_with("run")

        reopened = SessionStore(self.db_path)
        self.client.models.generate_content.reset_mock()
        # The model asks for the same tool. Dedup cache remains on disk.
        self.client.models.generate_content.side_effect = [
            response(call(call_id="call-2", dag_run_id="run")), response(Part(text="done")),
            response(text=json.dumps(self.data))]
        final = self.agent(reopened).resume(state.session_id, live=False)
        self.assertEqual(final["status"], "OK")
        self.logs.assert_called_once_with("run")
        self.assertEqual(final["metrics"]["model_attempts"], 7)
        self.assertEqual(final["metrics"]["repeated_tool_requests"], 1)
        self.assertEqual(len(final["observations"]), 1)
        sent = self.client.models.generate_content.call_args_list[0].kwargs["contents"]
        self.assertEqual(sent[1].parts[0].thought_signature, b"\xff\x00\x80")
        self.assertEqual(sent[2].role, "user")
        self.assertEqual(sent[2].parts[0].function_response.id, "call-1")
        self.assertEqual(reopened.load(state.session_id).status, "completed")
        n = self.client.models.generate_content.call_count
        self.assertEqual(self.agent(reopened).resume(state.session_id)["status"], "OK")
        self.assertEqual(self.client.models.generate_content.call_count, n)

    def test_partial_tool_batch_resumes_only_pending_call(self):
        self.client.models.generate_content.side_effect = [
            response(call(dag_run_id="run"),
                     call("tool_get_task_instances", "call-2", dag_run_id="run"))]
        self.instances.side_effect = KeyboardInterrupt
        first = self.run_start()
        self.assertEqual(first["status"], "PAUSED")
        state = self.store.load(first["session_id"])
        self.assertEqual(state.phase, "tools")
        self.assertEqual(len(state.pending_calls), 2)
        self.assertEqual(len(state.pending_results), 1)
        self.assertEqual(len(state.observations), 1)
        self.instances.side_effect = None
        self.client.models.generate_content.side_effect = [response(Part(text="done")),
                                                          response(text=json.dumps(self.data))]
        final = self.agent(SessionStore(self.db_path)).resume(state.session_id, live=False)
        self.assertEqual(final["status"], "OK")
        self.logs.assert_called_once_with("run")
        self.assertEqual(self.instances.call_count, 2)  # Only interrupted read was replayed.
        self.assertEqual(len(final["observations"]), 2)

    def test_changed_input_refuses_resume(self):
        self.client.models.generate_content.side_effect = ConnectError("TLS")
        result = self.run_start()
        self.csv.write_text("order_id\n9999\n")
        with self.assertRaises(self.runtime.SessionInputChanged):
            self.agent().resume(result["session_id"], live=False)

    def test_model_budget_persists(self):
        self.client.models.generate_content.side_effect = ConnectError("TLS")
        result = self.run_start(self.agent(max_model_attempts=2))
        self.assertEqual(result["status"], "ERROR")
        self.assertEqual(result["metrics"]["model_attempts"], 2)
        with self.assertRaisesRegex(ValueError, "Terminal"):
            self.agent().resume(result["session_id"], live=False)

    def test_finalization_resume_and_single_repair(self):
        self.client.models.generate_content.side_effect = [
            response(call(dag_run_id="run")), response(Part(text="done")),
            response(text='{"bad": true}'), *[ConnectError("TLS")] * 3]
        first = self.run_start()
        self.assertEqual(first["phase"], "finalize")
        self.assertEqual(first["status"], "PAUSED")
        self.client.models.generate_content.side_effect = [response(text='{"bad": true}')]
        final = self.agent(SessionStore(self.db_path)).resume(first["session_id"], live=False)
        self.assertEqual(final["status"], "ERROR")
        self.assertEqual(sum(e["kind"] == "invalid_diagnosis" for e in final["events"]), 2)
        self.logs.assert_called_once_with("run")

    def test_hooks_observe_without_overriding_permission(self):
        hooks = HookRegistry()
        observed = []
        hooks.register("post_tool_use", lambda event: observed.append(event["name"]))
        hooks.register("pre_tool_use", Mock(side_effect=RuntimeError("broken observer")))
        self.client.models.generate_content.side_effect = [
            response(call(dag_run_id="wrong")),
            response(call(call_id="call-2", dag_run_id="run")),
            response(Part(text="done")), response(text=json.dumps(self.data))]
        result = self.run_start(self.agent(hooks=hooks))
        self.assertEqual(result["status"], "OK")
        self.logs.assert_called_once_with("run")
        self.assertEqual(observed, ["tool_get_task_logs", "tool_get_task_logs"])
        self.assertTrue(any(e["kind"] == "hook_error" for e in result["events"]))


if __name__ == "__main__":
    unittest.main()
