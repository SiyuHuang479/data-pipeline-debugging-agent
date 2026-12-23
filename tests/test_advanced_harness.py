"""V3.3B offline tests: actual repository Airflow data shapes, fake Gemini."""
from __future__ import annotations

import contextlib
import io
import json
import unittest
from unittest.mock import Mock

import test_harness_runtime as baseline
from harness.context_manager import byte_size, evidence_payload, investigation_contents
from harness.state import AgentState, dump_content
from harness.task_tracker import assess_goal, verify_diagnosis_goal
from agent_reliability import Diagnosis
from harness.session_store import SessionStore

TASK = {"task_id": "validate_orders", "state": "failed", "try_number": 2}
DOWNSTREAM = {"task_id": "load_orders", "state": "upstream_failed", "try_number": 0}


def observation(eid, name, result, **args):
    return {"evidence_id": eid, "tool_name": name, "status": "ok",
            "arguments": args, "result": result}


def log_result(task="validate_orders", attempt=2, run="run", message="Duplicate order_id"):
    return {"dag_id": "orders", "dag_run_id": run, "task_id": task, "try_number": attempt,
            "errors": [{"type": "ValueError", "message": message}], "events": []}


def task_obs(tasks=None):
    return observation("E1", "tool_get_task_instances",
                       [TASK, DOWNSTREAM] if tasks is None else tasks, dag_run_id="run")


def log_obs(eid="E2", task="validate_orders", attempt=2, run="run", message="Duplicate order_id"):
    return observation(eid, "tool_get_task_logs", log_result(task, attempt, run, message),
                       dag_run_id=run, task_id=task, try_number=attempt)


class GoalTests(unittest.TestCase):
    def test_direct_failure_with_exact_attempt(self):
        plan, goal = assess_goal([task_obs(), log_obs()], "run")
        self.assertTrue(goal["ready"])
        self.assertEqual(goal["expected_status"], "diagnosed")
        self.assertEqual(goal["required_evidence_groups"], [["E1"], ["E2"]])
        self.assertEqual(len([t for t in plan if t["task_id"].startswith("logs:")]), 1)

    def test_wrong_run_wrong_attempt_empty_error_and_kb_do_not_count(self):
        for evidence in [log_obs(run="other"), log_obs(attempt=1), log_obs(message=" "),
                         observation("E2", "tool_search_knowledge",
                                     {"chunks": [{"chunk_id": "chunk_x", "text": "Duplicate order_id"}]})]:
            with self.subTest(evidence=evidence):
                _, goal = assess_goal([task_obs(), evidence], "run")
                self.assertFalse(goal["ready"])
        # A successful tool status with merely a returned metadata object is not log evidence.
        invalid = log_obs()
        invalid["result"]["task_id"] = "different_task"
        self.assertFalse(assess_goal([task_obs(), invalid], "run")[1]["ready"])

    def test_multiple_failed_tasks_each_need_logs(self):
        second = {"task_id": "extract_orders", "state": "failed", "try_number": 1}
        self.assertFalse(assess_goal([task_obs([TASK, second]), log_obs()], "run")[1]["ready"])
        self.assertTrue(assess_goal([task_obs([TASK, second]), log_obs(),
                                    log_obs("E3", "extract_orders", 1)], "run")[1]["ready"])

    def test_success_requires_explicit_run_metadata(self):
        healthy = task_obs([{"task_id": "validate_orders", "state": "success", "try_number": 1}])
        self.assertFalse(assess_goal([healthy], "run")[1]["ready"])
        run = observation("E2", "tool_get_pipeline_runs", [{"dag_run_id": "run", "state": "success"}])
        self.assertEqual(assess_goal([healthy, run], "run")[1]["expected_status"], "no_failure_observed")
        self.assertFalse(assess_goal([task_obs(), log_obs(), run], "run")[1]["ready"])

    def test_valid_but_inadequate_citation_is_rejected(self):
        _, goal = assess_goal([task_obs(), log_obs()], "run")
        d = Diagnosis(status="diagnosed", root_cause="Duplicate order_id",
                      runtime_evidence=[{"evidence_id": "E1", "observation": "failed"}],
                      knowledge_guidance=[], recommended_actions=[], limitations=[])
        with self.assertRaises(ValueError):
            verify_diagnosis_goal(d, goal)


class ContextTests(unittest.TestCase):
    def make_state(self):
        obs = [task_obs(), log_obs(message="Duplicate order_id " + "x" * 16000)]
        plan, goal = assess_goal(obs, "run")
        question = baseline.Content(role="user", parts=[baseline.Part.from_text(text="Debug orders")])
        model = baseline.Content(role="model", parts=[baseline.call(dag_run_id="run")])
        reply = baseline.Content(role="user", parts=[baseline.Part(
            function_response=baseline.FunctionResponse(name="tool_get_task_logs",
                response={"status": "ok", "result": "x" * 16000}, id="call-1"))])
        return AgentState(dataset="orders", run_id="run", question="Debug orders",
            model="gemini", setup_fingerprint="config", input_fingerprint="input",
            rag_enabled=True, max_steps=8, max_tool_requests=12, max_model_attempts=30,
            runtime_version="3.3b.1", schema_version=2, context_budget_bytes=4096,
            observations=obs, task_plan=plan, goal_status=goal,
            messages=[dump_content(m) for m in (question, model, reply)])

    def test_compaction_keeps_archive_and_no_orphan_function_parts(self):
        state = self.make_state()
        raw = state.model_dump_json()
        messages, stats = investigation_contents(state, baseline.Content, baseline.Part)
        self.assertTrue(stats["compacted"])
        self.assertLessEqual(stats["after_bytes"], 4096)
        self.assertLess(stats["after_bytes"], stats["before_bytes"])
        self.assertEqual([m.role for m in messages], ["user"])
        self.assertIn("Duplicate order_id", messages[0].parts[0].text)
        self.assertIn("E1", messages[0].parts[0].text)
        self.assertEqual(state.model_dump_json(), raw)  # original signatures/results unchanged

    def test_final_bundle_is_bounded_and_keeps_error_excerpt(self):
        state = self.make_state()
        payload, visible, compacted = evidence_payload(state, 3584)
        self.assertTrue(compacted)
        self.assertLessEqual(byte_size(payload), 3584)
        self.assertEqual({o["evidence_id"] for o in visible}, {"E1", "E2"})
        self.assertIn("Duplicate order_id", json.dumps(payload))
        self.assertGreater(len(state.observations[1]["result"]["errors"][0]["message"]), 16000)

    def test_uncompacted_content_preserves_binary_metadata(self):
        state = self.make_state()
        state.context_budget_bytes = 64000
        messages, stats = investigation_contents(state, baseline.Content, baseline.Part)
        self.assertFalse(stats["compacted"])
        self.assertEqual(messages[1].parts[0].thought_signature, b"\xff\x00\x80")
        self.assertEqual(messages[2].parts[0].function_response.id, "call-1")


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        baseline.RuntimeTests.setUp(self)
        self.client.models.generate_content.reset_mock()
        self.instances = Mock(return_value=[TASK, DOWNSTREAM])
        self.logs = Mock(return_value=log_result())
        def tool_get_task_instances(dag_run_id: str):
            return self.instances(dag_run_id)
        def tool_get_task_logs(dag_run_id: str, task_id: str, try_number: int = 1):
            return self.logs(dag_run_id, task_id, try_number)
        self.runtime.build_tools.return_value = [tool_get_task_instances, tool_get_task_logs]
        self.data["runtime_evidence"].append({"evidence_id": "E2", "observation": "Duplicate order_id in log"})

    def agent(self, advanced=True, **kw):
        return self.runtime.HarnessAgent(store=SessionStore(self.db_path), client=self.client,
            requester=baseline.ModelRequester(baseline.RequestLimiter(100), sleep=lambda _: None),
            advanced=advanced, **kw)

    def start(self, **kw):
        with contextlib.redirect_stdout(io.StringIO()):
            return self.agent(**kw).start("Debug orders", "orders", "run", live=False)

    def task_call(self):
        return baseline.response(baseline.call("tool_get_task_instances", "tasks", dag_run_id="run"))

    def log_call(self):
        return baseline.response(baseline.call("tool_get_task_logs", "logs", dag_run_id="run",
                                               task_id="validate_orders", try_number=2))

    def stop(self):
        return baseline.response(baseline.Part(text="done"))

    def final(self, data=None):
        return baseline.response(text=json.dumps(self.data if data is None else data))

    def test_early_stop_redirect_then_complete(self):
        self.client.models.generate_content.side_effect = [
            self.stop(), self.task_call(), self.log_call(), self.stop(), self.final()]
        result = self.start()
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["diagnosis"]["status"], "diagnosed")
        self.assertTrue(result["goal"]["ready"])
        self.assertEqual(result["metrics"]["goal_redirects"], 1)
        self.assertEqual(result["metrics"]["tool_executions"], 2)
        config = self.client.models.generate_content.call_args_list[1].kwargs["config"]
        self.assertIn("rejected early completion", config.system_instruction)

    def test_unmet_goal_yields_insufficient_without_final_model_call(self):
        self.client.models.generate_content.side_effect = [self.stop(), self.stop()]
        result = self.start(max_goal_redirects=1)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["diagnosis"]["status"], "insufficient_evidence")
        self.assertFalse(result["goal"]["ready"])
        self.assertEqual(result["metrics"]["model_attempts"], 2)
        self.assertEqual(result["metrics"]["stop_reason"], "goal_incomplete")

    def test_finalizer_repairs_missing_log_citation(self):
        incomplete = {**self.data, "runtime_evidence": self.data["runtime_evidence"][:1]}
        self.client.models.generate_content.side_effect = [
            self.task_call(), self.log_call(), self.stop(), self.final(incomplete), self.final()]
        result = self.start()
        self.assertEqual(result["diagnosis"]["status"], "diagnosed")
        self.assertEqual(sum(e["kind"] == "invalid_diagnosis" for e in result["events"]), 1)

    def test_compacted_session_resume_preserves_goal_and_tool_results(self):
        self.logs.return_value = log_result(message="Duplicate order_id " + "x" * 18000)
        self.client.models.generate_content.side_effect = [
            self.task_call(), self.log_call(), KeyboardInterrupt()]
        first = self.start(context_budget_bytes=4096, compact_after_rounds=1)
        self.assertEqual(first["status"], "PAUSED")
        saved = self.store.load(first["session_id"])
        self.assertEqual(saved.completed_rounds, 2)
        self.assertTrue(saved.goal_status["ready"])
        self.assertGreater(saved.context_stats["before_bytes"], 4096)
        self.assertLessEqual(saved.context_stats["after_bytes"], 4096)
        self.client.models.generate_content.side_effect = [self.stop(), self.final()]
        # Constructor defaults must not overwrite persisted advanced settings.
        result = self.agent(advanced=False).resume(first["session_id"], live=False)
        self.assertEqual(result["status"], "OK")
        self.assertEqual(result["diagnosis"]["status"], "diagnosed")
        self.assertEqual(result["metrics"]["context_budget_bytes"], 4096)
        self.assertEqual(result["metrics"]["tool_executions"], 2)
        self.instances.assert_called_once_with("run")
        self.logs.assert_called_once_with("run", "validate_orders", 2)
        self.assertGreater(result["metrics"]["context_compactions"], 0)
        self.assertEqual(len(result["observations"]), 2)

    def test_v33a_state_remains_readable(self):
        # Old checkpoint JSON did not have advanced fields.
        state = baseline.StateStoreTests().make_state()
        old = {k:v for k,v in state.model_dump().items() if k not in {
            "context_budget_bytes", "compact_after_rounds", "task_plan", "goal_status",
            "goal_redirects", "max_goal_redirects", "goal_feedback", "context_stats"}}
        recovered = AgentState.model_validate(old)
        self.assertFalse(recovered.advanced)
        self.store.save(recovered)
        self.assertEqual(self.store.list_sessions()[0]["runtime_version"], "3.3a.1")


if __name__ == "__main__":
    unittest.main()
