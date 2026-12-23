"""Offline integration tests for the V2 AFC tool adapter and paired evaluator."""
import contextlib
import importlib.util
import io
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]


def load_module(name, path, modules):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, modules):
        spec.loader.exec_module(module)
    return module


class AgentRagTests(unittest.TestCase):
    def setUp(self):
        google = types.ModuleType("google")
        google.genai = types.ModuleType("google.genai")
        google.genai.Client = Mock()
        google.genai.types = types.SimpleNamespace(
            GenerateContentConfig=Mock(side_effect=lambda **kw: kw),
            AutomaticFunctionCallingConfig=Mock(side_effect=lambda **kw: kw),
        )
        modules = {"google": google, "google.genai": google.genai}
        functions = {
            "airflow_tools": ("get_pipeline_run", "get_pipeline_runs", "get_task_instances", "get_task_logs"),
            "database_tools": ("get_table_schema", "run_sql"),
            "data_tools": ("inspect_csv",),
            "dataset_config": ("load_dataset_config",),
            "contract_validator": ("validate_against_contract",),
        }
        for name, members in functions.items():
            module = types.ModuleType(name)
            for member in members:
                setattr(module, member, Mock())
            modules[name] = module
        self.agent = load_module("rag_agent_test", "agent/debug_agent_afc.py", modules)
        self.config = {"name": "payments", "dag_id": "payments_dag",
                       "input": {"type": "csv", "path": "test.csv"},
                       "database": {"type": "postgresql", "table": "target"}, "columns": {}}
        self.agent.load_dataset_config.return_value = self.config
        self.search_module = types.ModuleType("knowledge_search")
        self.search_module.search_knowledge = Mock(return_value=[
            types.SimpleNamespace(rank=1, score=0.82701, chunk_id="chunk_example",
                                  source="knowledge/incidents/example.md", document_type="historical_incident",
                                  title="Example", h1="Incident", h2="Symptoms", h3=None,
                                  incident_name="Example", text="Timestamp error troubleshooting."),
        ])
        self.events = []

    def get_tool(self):
        tools = self.agent.build_tools("payments", self.config, rag_events=self.events)
        return next(tool for tool in tools if tool.__name__ == "tool_search_knowledge")

    def test_toggle_tools_and_prompt(self):
        enabled = self.agent.build_tools("payments", self.config, enable_rag=True)
        disabled = self.agent.build_tools("payments", self.config, enable_rag=False)
        self.assertEqual(len(disabled), 7)
        self.assertEqual(len(enabled), 8)
        self.assertEqual([f.__name__ for f in enabled[:-1]], [f.__name__ for f in disabled])
        self.assertIn("NOT evidence", self.agent.build_system_prompt(self.config, True))
        self.assertIn("tool_search_knowledge", self.agent.build_system_prompt(self.config, True))
        self.assertIn("use separate", self.agent.build_system_prompt(self.config, True))
        self.assertIn("Do not attach knowledge", self.agent.build_system_prompt(self.config, True))
        self.assertNotIn("tool_search_knowledge", self.agent.build_system_prompt(self.config, False))

    def test_result_has_citation_and_structured_trace(self):
        with patch.dict(sys.modules, {"knowledge_search": self.search_module}), contextlib.redirect_stdout(io.StringIO()):
            result = self.get_tool()("  invalid timestamp  ", 3)
        self.search_module.search_knowledge.assert_called_once_with(
            query="invalid timestamp", client=self.agent.client, top_k=3)
        self.assertEqual(result["status"], "ok")
        chunk = result["chunks"][0]
        self.assertEqual(chunk["citation_id"], "[KB:chunk_example]")
        self.assertEqual(chunk["heading_path"], ["Incident", "Symptoms"])
        self.assertIn("troubleshooting", chunk["text"])
        self.assertEqual(self.events[0]["chunks"][0]["chunk_id"], "chunk_example")
        self.assertNotIn("text", self.events[0]["chunks"][0])

    def test_empty_and_invalid_queries(self):
        self.search_module.search_knowledge.return_value = []
        with patch.dict(sys.modules, {"knowledge_search": self.search_module}), contextlib.redirect_stdout(io.StringIO()):
            tool = self.get_tool()
            self.assertEqual(tool("test")["status"], "empty")
            for query, top_k in [("", 5), ("x" * 1501, 5), ("test", 0), ("test", 6)]:
                self.assertEqual(tool(query, top_k)["status"], "error")
        self.search_module.search_knowledge.assert_called_once()
        self.assertEqual(len(self.events), 5)

    def test_unavailable_retrieval_is_nonfatal(self):
        self.search_module.search_knowledge.side_effect = FileNotFoundError("private path")
        with patch.dict(sys.modules, {"knowledge_search": self.search_module}), contextlib.redirect_stdout(io.StringIO()):
            result = self.get_tool()("timestamp")
        self.assertEqual(result["status"], "error")
        self.assertEqual(result["error_type"], "FileNotFoundError")
        self.assertNotIn("private path", str(result))
        self.assertEqual(self.events[0]["status"], "error")

    def test_generate_content_receives_matching_toolset(self):
        self.agent.client.models.generate_content.return_value = types.SimpleNamespace(text="Diagnosis")
        for mode in (True, False):
            self.assertEqual(self.agent.debug_pipeline("Question", "payments", enable_rag=mode), "Diagnosis")
            config = self.agent.client.models.generate_content.call_args.kwargs["config"]
            self.assertEqual(len(config["tools"]), 8 if mode else 7)
            self.assertEqual("tool_search_knowledge" in config["system_instruction"], mode)

    def test_structured_runtime_observations(self):
        events = []
        tools = {t.__name__: t for t in self.agent.build_tools(
            "payments", self.config, run_id="exact-run", tool_events=events)}
        raw = {"message": "invalid timestamp"}
        self.agent.get_task_logs.return_value = raw
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertIs(tools["tool_get_task_logs"]("exact-run", "validate"), raw)
            self.assertIn("error", tools["tool_get_task_logs"]("wrong-run", "validate"))
            self.agent.get_task_logs.side_effect = RuntimeError("network")
            with self.assertRaises(RuntimeError):
                tools["tool_get_task_logs"]("exact-run", "validate")
        self.assertEqual(events[0]["arguments"]["dag_run_id"], "exact-run")
        self.assertEqual(events[0]["result"], raw)
        self.assertEqual([e["status"] for e in events], ["ok", "error", "error"])

    def test_cli_disables_rag(self):
        self.agent.debug_pipeline = Mock(return_value="Diagnosis")
        with patch.object(sys, "argv", ["debug_agent_afc.py", "payments", "--no-rag"]), contextlib.redirect_stdout(io.StringIO()):
            self.agent.main()
        self.assertFalse(self.agent.debug_pipeline.call_args.kwargs["enable_rag"])


class PairedEvaluationTests(unittest.TestCase):
    def setUp(self):
        airflow = types.ModuleType("airflow_tools")
        for fn in ("trigger_pipeline", "wait_for_pipeline", "get_task_instances", "get_task_logs"):
            setattr(airflow, fn, Mock())
        airflow.trigger_pipeline.return_value = {"dag_run_id": "exact-run"}
        airflow.wait_for_pipeline.return_value = {"state": "failed"}
        airflow.get_task_instances.return_value = [{"task_id": "validate", "state": "failed"}]
        airflow.get_task_logs.return_value = {"message": "invalid timestamp"}
        dataset = types.ModuleType("dataset_config")
        dataset.load_dataset_config = Mock()
        agent = types.ModuleType("debug_agent_afc")
        agent.MODEL = "mock-model"
        agent.debug_pipeline = Mock()
        self.evaluator = load_module("rag_eval_test", "evaluation/run_evaluation.py",
                                     {"airflow_tools": airflow, "dataset_config": dataset, "debug_agent_afc": agent})
        self.airflow = airflow
        self.agent = agent
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        path = Path(self.temp.name)
        self.input = path / "input.csv"
        self.healthy = path / "healthy.csv"
        self.incident = path / "incident.csv"
        self.healthy.write_text("healthy")
        self.incident.write_text("bad timestamp")
        self.input.write_text("healthy")
        dataset.load_dataset_config.return_value = {"dag_id": "test", "input": {"path": str(self.input)}}
        self.case = {"name": "invalid_time", "dataset": "payments", "fixture": str(self.incident),
                     "healthy_fixture": str(self.healthy), "expected_failed_task": "validate",
                     "expected_log_keywords": ["invalid"], "diagnosis_keyword_groups": [["timestamp"]]}

    def test_paired_same_run_and_fixture_restored(self):
        def diagnose(**kwargs):
            self.assertEqual(self.input.read_text(), "bad timestamp")
            self.assertEqual(kwargs["run_id"], "exact-run")
            if kwargs["enable_rag"]:
                kwargs["rag_events"].append({"status": "ok", "chunks": [{"chunk_id": "x"}]})
                return "invalid timestamp [KB:x]"
            return "unknown"
        self.agent.debug_pipeline.side_effect = diagnose
        with contextlib.redirect_stdout(io.StringIO()):
            results = self.evaluator.run_case(self.case, ("off", "on"))
        self.airflow.trigger_pipeline.assert_called_once_with("test")
        self.assertEqual(self.agent.debug_pipeline.call_count, 2)
        self.assertEqual([r["status"] for r in results], ["FAIL", "PASS"])
        self.assertEqual(results[1]["retrieval"]["unretrieved_citation_ids"], [])
        comparison = self.evaluator.compare_paired(results)
        self.assertEqual(comparison["paired_cases"], 1)
        self.assertEqual(comparison["paired_accuracy_delta"], 1.0)
        self.assertEqual(self.input.read_text(), "healthy")

    def test_one_agent_error_does_not_prevent_other_mode(self):
        self.agent.debug_pipeline.side_effect = [RuntimeError("quota"), "invalid timestamp"]
        with contextlib.redirect_stdout(io.StringIO()):
            results = self.evaluator.run_case(self.case, ("off", "on"))
        self.assertEqual([r["status"] for r in results], ["ERROR", "PASS"])
        self.assertEqual(self.evaluator.compare_paired(results)["paired_cases"], 0)
        self.assertIsNone(self.evaluator.compare_paired(results)["paired_accuracy_delta"])
        self.assertEqual(self.input.read_text(), "healthy")

    def test_setup_failure_does_not_call_agent(self):
        self.airflow.wait_for_pipeline.return_value = {"state": "success"}
        with contextlib.redirect_stdout(io.StringIO()):
            results = self.evaluator.run_case(self.case, ("off", "on"))
        self.agent.debug_pipeline.assert_not_called()
        self.assertEqual([r["status"] for r in results], ["ERROR", "ERROR"])
        self.assertEqual(self.input.read_text(), "healthy")

    def test_citation_provenance(self):
        audit = self.evaluator.summarize_retrieval(
            "Known [KB:x], invented [KB:y], repeated [KB:x].",
            [{"status": "ok", "chunks": [{"chunk_id": "x"}]}],
        )
        self.assertEqual(audit["cited_chunk_ids"], ["x", "y"])
        self.assertEqual(audit["unretrieved_citation_ids"], ["y"])

    def test_grouped_citations_cannot_bypass_provenance_audit(self):
        # Real AFC output sometimes groups two references in one bracket.
        audit = self.evaluator.summarize_retrieval(
            "Known and unknown [KB:chunk_x, KB:chunk_y]. "
            "Repeated [KB:chunk_x] [KB:chunk_z]. Ordinary KB:chunk_not_cited.",
            [{"status": "ok", "chunks": [{"chunk_id": "chunk_x"}, {"chunk_id": "chunk_z"}]}],
        )
        self.assertEqual(audit["cited_chunk_ids"], ["chunk_x", "chunk_y", "chunk_z"])
        self.assertEqual(audit["unretrieved_citation_ids"], ["chunk_y"])


if __name__ == "__main__":
    unittest.main()
