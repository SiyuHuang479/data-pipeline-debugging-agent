"""V3 offline tests; no requests to Gemini or Airflow."""
import importlib.util
import json
import sys
import types as pytypes
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))

from agent_reliability import (
    Diagnosis, ModelRequester, RequestLimiter, ToolExecutor, Trace,
    retry_delay, validate_provenance,
)


class QuotaError(Exception):
    code = 429


class ConnectError(Exception):
    pass


class ReliabilityTests(unittest.TestCase):
    def test_rolling_window_and_retry_hint(self):
        now = [0.0]
        def sleep(seconds):
            now[0] += seconds
        trace = Trace(live=False)
        limiter = RequestLimiter(2, 65, clock=lambda: now[0], sleep=sleep)
        limiter.acquire(trace)
        limiter.acquire(trace)
        limiter.acquire(trace)
        self.assertEqual(now[0], 65)
        self.assertEqual(trace.metrics()["rate_limit_wait_seconds"], 65)
        self.assertEqual(retry_delay(QuotaError("Please retry in 18.4s."), 1), 20.4)
        self.assertIsNone(retry_delay(QuotaError("Daily quota exhausted"), 1))

    def test_nonretryable_and_bounded_retries(self):
        trace = Trace(live=False)
        requester = ModelRequester(RequestLimiter(12), max_attempts=3, sleep=lambda _: None)
        permanent = Mock(side_effect=ValueError("bad request"))
        with self.assertRaises(ValueError):
            requester.call(permanent, trace, "test")
        self.assertEqual(permanent.call_count, 1)
        transient = Mock(side_effect=ConnectError("proxy"))
        with self.assertRaises(ConnectError):
            requester.call(transient, trace, "test")
        self.assertEqual(transient.call_count, 3)

    def test_tool_dedup_allowlist_and_limits(self):
        actual = Mock(return_value={"value": 1})
        def inspect_data(sample_size: int = 5):
            return actual(sample_size)
        trace = Trace(live=False)
        runner = ToolExecutor([inspect_data], trace, max_requests=4)
        first = runner.execute("inspect_data", {})
        second = runner.execute("inspect_data", {"sample_size": 5.0})
        self.assertEqual(first["evidence_id"], second["evidence_id"])
        self.assertTrue(second["cached"])
        self.assertEqual(runner.execute("inspect_data", {"sample_size": "5"})["status"], "error")
        self.assertEqual(runner.execute("write_database", {})["status"], "error")
        self.assertEqual(runner.execute("inspect_data", {})["status"], "error")
        actual.assert_called_once_with(5)
        self.assertEqual(trace.metrics()["tool_executions"], 1)
        self.assertEqual(trace.metrics()["repeated_tool_requests"], 1)

    def test_provenance_rejects_kb_as_runtime_and_fake_citation(self):
        trace = Trace(live=False)
        trace.observations = [
            {"tool_name": "tool_search_knowledge", "status": "ok", "evidence_id": "E1",
             "result": {"chunks": [{"chunk_id": "chunk_real"}]}},
            {"tool_name": "tool_get_task_logs", "status": "ok", "evidence_id": "E2", "result": {}},
        ]
        data = {
            "status": "diagnosed", "root_cause": "Bad datetime",
            "runtime_evidence": [{"evidence_id": "E2", "observation": "Log error"}],
            "knowledge_guidance": [{"chunk_id": "chunk_real", "guidance": "Check formatting"}],
            "recommended_actions": ["Fix upstream"], "limitations": [],
        }
        validate_provenance(Diagnosis.model_validate(data), trace)
        data["runtime_evidence"][0]["evidence_id"] = "E1"
        with self.assertRaisesRegex(ValueError, "non-runtime"):
            validate_provenance(Diagnosis.model_validate(data), trace)
        data["runtime_evidence"][0]["evidence_id"] = "E2"
        data["knowledge_guidance"][0]["chunk_id"] = "chunk_fake"
        with self.assertRaisesRegex(ValueError, "unretrieved"):
            validate_provenance(Diagnosis.model_validate(data), trace)
        data["knowledge_guidance"][0]["chunk_id"] = "chunk_real"
        data["root_cause"] = "Bad datetime [KB:invented]"
        with self.assertRaisesRegex(ValueError, "inline citations"):
            validate_provenance(Diagnosis.model_validate(data), trace)


class FakePart:
    def __init__(self, *, text=None, function_call=None, function_response=None):
        self.text = text
        self.function_call = function_call
        self.function_response = function_response

    @classmethod
    def from_text(cls, *, text):
        return cls(text=text)


def record(**kwargs):
    return pytypes.SimpleNamespace(**kwargs)


def developer_content(*, role, parts):
    """Mirror the Gemini Developer API's allowed content roles."""
    if role not in {"user", "model"}:
        raise ValueError(f"Unsupported Developer API content role: {role}")
    return record(role=role, parts=parts)


def response(*parts, text=None):
    return record(candidates=[record(content=record(role="model", parts=list(parts)))], text=text)


class ManualLoopTests(unittest.TestCase):
    def setUp(self):
        sdk = pytypes.ModuleType("google.genai")
        sdk.types = record(
            Content=developer_content, Part=FakePart, FunctionResponse=record,
            GenerateContentConfig=record, AutomaticFunctionCallingConfig=record,
        )
        google = pytypes.ModuleType("google")
        google.genai = sdk
        afc = pytypes.ModuleType("debug_agent_afc")
        afc.MODEL = "mock-model"
        afc.load_dataset_config = Mock(return_value={})
        afc.validate_supported_environment = Mock()
        afc.build_system_prompt = Mock(return_value="Base\nYour final answer must contain exactly these sections:")
        afc.build_debug_question = Mock()
        self.actual = Mock(return_value={"errors": ["bad datetime"]})
        def tool_get_task_logs(dag_run_id: str):
            return self.actual(dag_run_id)
        afc.build_tools = Mock(return_value=[tool_get_task_logs])
        spec = importlib.util.spec_from_file_location("manual_test_module", ROOT / "agent/debug_agent_manual.py")
        self.module = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {"google": google, "google.genai": sdk, "debug_agent_afc": afc}):
            spec.loader.exec_module(self.module)
        self.client = record(models=record(generate_content=Mock()))
        self.requester = ModelRequester(RequestLimiter(12), sleep=lambda _: None)
        self.data = {
            "status": "diagnosed", "root_cause": "Invalid datetime",
            "runtime_evidence": [{"evidence_id": "E1", "observation": "Log: bad datetime"}],
            "knowledge_guidance": [], "recommended_actions": ["Inspect the producer"], "limitations": [],
        }

    def make_agent(self, **kwargs):
        return self.module.ManualAgent(client=self.client, requester=self.requester, **kwargs)

    def test_full_manual_loop_and_retry_without_replaying_tools(self):
        call = record(name="tool_get_task_logs", args={"dag_run_id": "exact-run"}, id="call-id")
        first = response(FakePart(function_call=call))
        finished = response(FakePart(text="done"))
        final = response(text=json.dumps(self.data))
        self.client.models.generate_content.side_effect = [first, ConnectError("TLS"), finished, final]
        result = self.make_agent().diagnose("Debug", run_id="exact-run", trace=Trace(live=False))
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["metrics"]["model_attempts"], 4)
        self.assertEqual(result["metrics"]["model_retries"], 1)
        self.actual.assert_called_once_with("exact-run")
        self.assertEqual(result["diagnosis"]["status"], "diagnosed")
        invocations = self.client.models.generate_content.call_args_list
        self.assertTrue(invocations[0].kwargs["config"].automatic_function_calling.disable)
        # The model content (and its metadata) is retained for the next request.
        self.assertIs(invocations[1].kwargs["contents"][1], first.candidates[0].content)
        self.assertEqual(invocations[1].kwargs["contents"][2].role, "user")
        self.assertEqual(invocations[1].kwargs["contents"][2].parts[0].function_response.id, "call-id")
        self.assertEqual(invocations[-1].kwargs["config"].response_mime_type, "application/json")
        self.assertFalse(hasattr(invocations[-1].kwargs["config"], "tools"))
        self.assertNotIn("short text signal", invocations[-1].kwargs["config"].system_instruction)

    def test_step_limit_and_schema_repair(self):
        call = record(name="tool_get_task_logs", args={"dag_run_id": "exact-run"}, id=None)
        self.client.models.generate_content.side_effect = [
            response(FakePart(function_call=call)),
            response(text='{"invalid": true}'),
            response(text=json.dumps(self.data)),
        ]
        result = self.make_agent(max_steps=1).diagnose("Debug", trace=Trace(live=False))
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["metrics"]["stop_reason"], "step_limit")
        self.assertEqual(result["metrics"]["model_attempts"], 3)
        self.actual.assert_called_once()

    def test_failure_keeps_trace(self):
        self.client.models.generate_content.side_effect = ValueError("bad request")
        result = self.make_agent().diagnose("Debug", trace=Trace(live=False))
        self.assertEqual(result["status"], "ERROR")
        self.assertEqual(result["metrics"]["model_attempts"], 1)
        self.assertEqual(result["metrics"]["stop_reason"], "error")


class ManualEvaluatorTests(unittest.TestCase):
    def test_diagnosis_status_and_knowledge_exclusion(self):
        harness = pytypes.ModuleType("run_evaluation")
        harness.ROOT = ROOT
        harness.load_cases = Mock()
        harness.run_case = Mock()
        harness.summarize_mode = Mock()
        harness.evaluate_diagnosis = Mock(return_value=(True, []))
        manual = pytypes.ModuleType("debug_agent_manual")
        manual.ManualAgent = Mock()
        spec = importlib.util.spec_from_file_location(
            "manual_evaluation_test", ROOT / "evaluation/run_manual_evaluation.py")
        module = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {"run_evaluation": harness, "debug_agent_manual": manual}):
            spec.loader.exec_module(module)
        agent = Mock()
        agent.diagnose.return_value = {
            "status": "OK", "metrics": {"elapsed_seconds": 1}, "observations": [],
            "diagnosis": {
                "status": "insufficient_evidence", "root_cause": "Unknown",
                "runtime_evidence": [], "recommended_actions": [],
                "knowledge_guidance": [{"chunk_id": "fake", "guidance": "historical 1003"}],
            },
        }
        with patch("builtins.print"):
            result = module.make_evaluator(agent)(
                {"name": "case", "dataset": "orders", "diagnosis_keyword_groups": [["1003"]]},
                "exact-run", "on", 1.0)
        self.assertEqual(result["status"], "FAIL")
        self.assertNotIn("1003", harness.evaluate_diagnosis.call_args.args[0])
        agent.diagnose.assert_called_once()
        self.assertEqual(agent.diagnose.call_args.args[2], "exact-run")


if __name__ == "__main__":
    unittest.main()
