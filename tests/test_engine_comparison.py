"""Offline tests for the common rubric and paired-engine metrics."""
import contextlib
import io
import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "evaluation"))
from diagnosis_grader import grade_diagnosis, group_matches, normalize_afc, normalize_manual
from test_rag_integration import load_module

CASE = {
    "name": "duplicate_rows", "dataset": "orders",
    "root_cause_groups": [["order_id"], ["duplicate", "duplicated"]],
    "detail_groups": [["1003"]],
    "expected_failed_task": "validate_orders",
    "expected_log_keywords": ["duplicate order_id"],
}
RUN = "exact-run"
TEXT = """## Root Cause
The input contains duplicate order_id values.
**Evidence:** validate_orders failed; logs reported duplicate order_id values.
**Recommended Action**
Fix the source file, then rerun."""
OBS = {"tool_name": "tool_get_task_logs", "status": "ok",
       "arguments": {"dag_run_id": RUN, "task_id": "validate_orders", "try_number": 1},
       "result": {"error_message": "Data validation failed: duplicate order_id values detected"}}


class GraderTests(unittest.TestCase):
    def test_correct_cause_without_unreported_id(self):
        grade = grade_diagnosis(CASE, RUN, normalize_afc(TEXT), [OBS])
        self.assertEqual(grade["status"], "PASS")
        self.assertEqual(grade["detail_coverage"], 0.0)
        self.assertTrue(grade["format_complete"])
        self.assertTrue(grade["failed_task_mentioned_in_evidence"])

    def test_exact_id_boundary(self):
        self.assertFalse(group_matches("10030", [["1003"]])[0]["passed"])
        self.assertTrue(group_matches("ID=1003.", [["1003"]])[0]["passed"])

    def test_root_not_from_recommendations_or_kb(self):
        root = normalize_afc("Root Cause: Unknown\nEvidence\n"
                             "Historical duplicate order_id example [KB:chunk_a]\n"
                             "Recommended Action: Inspect duplicate order_id.")
        self.assertFalse(grade_diagnosis(CASE, RUN, root, [OBS])["passed"])
        self.assertNotIn("duplicate", root["evidence_text"])

    def test_cited_current_root_cause_is_not_discarded(self):
        # AFC may append citations to its valid current-run root cause.
        answer = TEXT.replace("duplicate order_id values.\n", 
                              "duplicate order_id values [KB:chunk_a] [KB:chunk_b].\n", 1)
        normalized = normalize_afc(answer)
        self.assertIn("duplicate order_id", normalized["root_cause"])
        self.assertNotIn("[KB:", normalized["root_cause"])
        self.assertTrue(grade_diagnosis(CASE, RUN, normalized, [OBS])["passed"])
        self.assertFalse(grade_diagnosis(CASE, RUN, normalized, [])["passed"])

    def test_citation_without_diagnosis_is_not_a_root_cause(self):
        normalized = normalize_afc("Root Cause\n[KB:chunk_a]\nEvidence\n"
                                   "Historical duplicate order_id [KB:chunk_b]\n"
                                   "Recommended Action\nFix duplicates.")
        self.assertEqual(normalized["status"], "missing_root_cause")
        self.assertFalse(grade_diagnosis(CASE, RUN, normalized, [OBS])["passed"])

    def test_exact_run_and_runtime_only(self):
        for wrong in (
            {**OBS, "tool_name": "tool_search_knowledge"},
            {**OBS, "status": "error"},
            {**OBS, "arguments": {**OBS["arguments"], "dag_run_id": "old-run"}},
            {**OBS, "arguments": {**OBS["arguments"], "task_id": "other_task"}},
            {**OBS, "result": {"message": "unrelated failure"}},
        ):
            self.assertFalse(grade_diagnosis(CASE, RUN, normalize_afc(TEXT), [wrong])["passed"])

    def test_manual_same_rubric(self):
        diagnosis = {
            "status": "diagnosed", "root_cause": "Duplicate order_id values.",
            "runtime_evidence": [{"observation": "validate_orders log reports duplicates."}],
            "knowledge_guidance": [{"guidance": "Earlier incident ID 1003."}],
        }
        result = grade_diagnosis(CASE, RUN, normalize_manual(diagnosis), [OBS])
        self.assertTrue(result["passed"])
        self.assertEqual(result["detail_coverage"], 0)
        diagnosis["status"] = "insufficient_evidence"
        self.assertFalse(grade_diagnosis(CASE, RUN, normalize_manual(diagnosis), [OBS])["passed"])


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        harness = types.ModuleType("run_evaluation")
        harness.ROOT = ROOT
        harness.MODEL = "mock-model"
        harness.run_case = Mock()
        harness.summarize_mode = Mock()
        harness.summarize_retrieval = Mock(return_value={})
        harness.debug_pipeline = Mock()
        manual = types.ModuleType("debug_agent_manual")
        manual.ManualAgent = Mock()
        self.mod = load_module("engine_comparison_test", "evaluation/run_engine_comparison.py",
                               {"run_evaluation": harness, "debug_agent_manual": manual})
        self.harness = harness

    def test_benchmark_expansion(self):
        cases = self.mod.load_benchmark()
        self.assertEqual(len(cases), 12)
        self.assertEqual({c["dataset"] for c in cases}, {"orders", "payments"})
        self.assertEqual(sum(c["fixture"].startswith("data/incidents/v3/") for c in cases), 4)

    def test_paired_run_and_error_isolation(self):
        def afc(question, dataset, **kwargs):
            self.assertEqual(kwargs["run_id"], RUN)
            self.assertTrue(kwargs["enable_rag"])
            kwargs["tool_events"].append(OBS)
            return TEXT
        self.harness.debug_pipeline.side_effect = afc
        manual = Mock()
        manual.diagnose.return_value = {"status": "ERROR", "error": "quota", "observations": []}
        runner = self.mod.make_evaluator(manual, True, 0)
        with contextlib.redirect_stdout(io.StringIO()):
            a = runner(CASE, RUN, "afc", 1.0)
            m = runner(CASE, RUN, "manual", 1.0)
        self.assertEqual(a["status"], "PASS")
        self.assertIsNone(a["comparison_metrics"]["model_attempts"])
        self.assertEqual(m["status"], "ERROR")
        self.assertEqual(manual.diagnose.call_args.args[2], RUN)
        out = self.mod.compare_paired([a, m])
        self.assertEqual(out["completed_pairs"], 0)
        self.assertEqual(len(out["excluded"]), 1)

    def test_pair_comparison_only_same_run(self):
        metrics = {"tool_executions": 3}
        grade = {"detail_coverage": 0}
        row = dict(case="test", dataset="orders", dag_run_id=RUN,
                   status="PASS", comparison_metrics=metrics, grade=grade,
                   diagnosis_elapsed_seconds=10)
        afc = {**row, "engine": "afc", "status": "FAIL"}
        manual = {**row, "engine": "manual"}
        out = self.mod.compare_paired([afc, manual])
        self.assertEqual(out["completed_pairs"], 1)
        self.assertEqual(len(out["manual_improved"]), 1)
        self.assertEqual(out["paired_metrics"]["manual"]["accuracy"], 1)
        manual["dag_run_id"] = "another-run"
        self.assertEqual(self.mod.compare_paired([afc, manual])["completed_pairs"], 0)


if __name__ == "__main__":
    unittest.main()
