"""Phase 0 regression tests. Run from the repository root.

Uses the standard library only; mocks external APIs and does not change data.
"""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))
from knowledge_retrieval import (  # noqa: E402
    ChunkingConfig, Document, build_chunks, chunk_documents, load_documents,
    validate_chunks,
)


class ChunkingTests(unittest.TestCase):
    def setUp(self):
        self.document = Document("knowledge/incidents/example.md", "historical_incident", """# Historical Incidents

## Purpose

Introductory context.

# Incident 1 — Identifier Datatype Change

## Symptoms

A unique first symptom.

## Root Cause

A producer change.

## Evidence

An input type mismatch.

## Resolution

Restore the representation.

## Lessons

Verify the intended schema.

# Incident 2 — Invalid Timestamp

## Symptoms

A unique second symptom.

## Root Cause

A formatting regression.

# Cross-Incident Patterns

## Pattern

Keep this general guidance.

# Retrieval Guidance

### Timestamp

The query context belongs here.
""")

    def test_multiple_h1_incident_records_and_general_sections(self):
        chunks = chunk_documents([self.document])
        incidents = {c.incident_name for c in chunks if c.incident_name}
        self.assertEqual(incidents, {"Incident 1 — Identifier Datatype Change",
                                     "Incident 2 — Invalid Timestamp"})
        first = next(c for c in chunks if c.incident_name and "Incident 1" in c.incident_name)
        for heading in ("Symptoms", "Root Cause", "Evidence", "Resolution", "Lessons"):
            self.assertIn(heading, first.text)
        self.assertTrue(any("Keep this general guidance." in c.text and c.incident_name is None
                            for c in chunks))
        self.assertFalse(validate_chunks([self.document], chunks)["errors"])

    def test_missing_incident_detected(self):
        chunks = [c for c in chunk_documents([self.document])
                  if c.incident_name != "Incident 2 — Invalid Timestamp"]
        errors = validate_chunks([self.document], chunks)["errors"]
        self.assertTrue(any("source coverage failed" in e for e in errors))
        self.assertTrue(any("missing incident record" in e for e in errors))

    def test_h2_incident_records(self):
        document = Document("incidents/h2.md", "historical_incident", """# History
## Purpose
Intro.
## Incident 1 — Example
### Symptoms
Symptom.
### Root Cause
Cause.
### Resolution
Fix.
## General Guidance
Guidance.
""")
        chunks = chunk_documents([document])
        self.assertEqual(sum(bool(c.incident_name) for c in chunks), 1)
        self.assertFalse(validate_chunks([document], chunks)["errors"])

    def test_multiple_h1_normal_document_and_root_preamble(self):
        document = Document("runbooks/example.md", "runbook", """Preamble before the first heading.
# First
## Detail
First body.
# Second
### Skipped level
Second body.
```text
# not a heading
```
# Third
Last body.
""")
        chunks = chunk_documents([document])
        self.assertTrue(any(c.h1 == "Second" and c.h3 == "Skipped level" for c in chunks))
        self.assertTrue(any(c.h1 == "Third" for c in chunks))
        self.assertFalse(validate_chunks([document], chunks)["errors"])

    def test_oversized_incident_retains_identity(self):
        body = "\n\n".join(f"Record detail number {i}. " + "Evidence explains the problem. " * 20
                           for i in range(10))
        document = Document("incidents/large.md", "historical_incident",
                            "# History\n## Incident 1 — Long example\n### Symptoms\n" + body)
        cfg = ChunkingConfig(40, 100, 120, 150, 12)
        chunks = chunk_documents([document], cfg)
        self.assertGreater(len(chunks), 1)
        self.assertEqual(len({c.parent_id for c in chunks}), 1)
        self.assertTrue(all(c.incident_name == "Incident 1 — Long example" for c in chunks))
        self.assertTrue(all(c.token_count <= cfg.hard_max_tokens for c in chunks))
        self.assertFalse(validate_chunks([document], chunks, cfg)["errors"])

    def test_repeated_heading_ids_unique(self):
        document = Document("runbooks/repeated.md", "runbook", "# Test\n## Symptom\nFirst.\n## Symptom\nSecond.")
        chunks = chunk_documents([document])
        self.assertEqual(len({c.chunk_id for c in chunks}), 2)
        self.assertFalse(validate_chunks([document], chunks)["errors"])

    def test_build_chunks_blocks_validation_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "runbooks"
            path.mkdir()
            (path / "example.md").write_text("# Example\n## First\nFirst.\n## Second\nSecond.")
            self.assertEqual(len(build_chunks(Path(tmp))), 2)
            with patch("knowledge_retrieval.chunk_documents", return_value=[]):
                with self.assertRaises(ValueError):
                    build_chunks(Path(tmp))
            original = chunk_documents(load_documents(Path(tmp)))
            with patch("knowledge_retrieval.chunk_documents", return_value=original[:1]):
                with self.assertRaisesRegex(ValueError, "source coverage failed"):
                    build_chunks(Path(tmp))

    @unittest.skipUnless((ROOT / "knowledge").is_dir(), "Actual Knowledge Base is not present")
    def test_actual_knowledge_base(self):
        documents = load_documents(ROOT / "knowledge")
        chunks = build_chunks(ROOT / "knowledge")
        self.assertFalse(validate_chunks(documents, chunks)["errors"])
        incidents = {c.incident_name for c in chunks if c.incident_name}
        for number in range(1, 6):
            self.assertTrue(any(name.startswith(f"Incident {number} —") for name in incidents),
                            f"Missing incident {number}")


class CLIAndSchemaTests(unittest.TestCase):
    def setUp(self):
        google = types.ModuleType("google")
        google.genai = types.ModuleType("google.genai")
        google.genai.Client = Mock()
        google.genai.types = types.SimpleNamespace()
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
        spec = importlib.util.spec_from_file_location("phase0_agent", ROOT / "agent/debug_agent_afc.py")
        self.agent = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, modules):
            spec.loader.exec_module(self.agent)
        self.config = {"name": "payments", "dag_id": "payments_dag",
                       "input": {"type": "csv", "path": "test.csv"},
                       "database": {"type": "postgresql", "table": "target"}, "columns": {}}
        self.agent.load_dataset_config.return_value = self.config

    def test_custom_question_and_exact_run(self):
        build = self.agent.build_debug_question
        self.assertIn("latest run", build("payments"))
        self.assertEqual(build("payments", "Custom question"), "Custom question")
        result = build("payments", "Custom question", "old-run")
        self.assertIn("Custom question", result)
        self.assertIn("old-run", result)
        self.assertIn("only this exact run", result)
        self.assertIn("old-run", build("payments", run_id="old-run"))

    def test_cli_passes_both_arguments(self):
        self.agent.debug_pipeline = Mock(return_value="Mock diagnosis")
        with patch.object(sys, "argv", ["debug_agent_afc.py", "payments", "--question", "My question", "--run-id", "old-run"]):
            with contextlib.redirect_stdout(io.StringIO()):
                self.agent.main()
        kwargs = self.agent.debug_pipeline.call_args.kwargs
        self.assertEqual(kwargs["dataset_name"], "payments")
        self.assertEqual(kwargs["run_id"], "old-run")
        self.assertIn("My question", kwargs["question"])

    def test_explicit_run_tool_scope(self):
        self.agent.get_pipeline_run.return_value = {"dag_run_id": "old-run", "state": "failed"}
        self.agent.get_task_instances.return_value = []
        self.agent.get_task_logs.return_value = {"errors": []}
        tools = {t.__name__: t for t in self.agent.build_tools("payments", self.config, run_id="old-run")}
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(tools["tool_get_pipeline_runs"]()[0]["dag_run_id"], "old-run")
            self.assertIn("error", tools["tool_get_task_instances"]("wrong-run"))
            self.assertIn("error", tools["tool_get_task_logs"]("wrong-run", "validate"))
            tools["tool_get_task_instances"]("old-run")
            tools["tool_get_task_logs"]("old-run", "validate")
        self.agent.get_pipeline_run.assert_called_once_with("payments_dag", "old-run")
        self.agent.get_pipeline_runs.assert_not_called()
        self.agent.get_task_instances.assert_called_once_with("payments_dag", "old-run")
        self.agent.get_task_logs.assert_called_once_with("payments_dag", "old-run", "validate", 1)

    def test_case_schema(self):
        cases = json.loads((ROOT / "evaluation/cases.json").read_text())
        self.assertEqual(len(cases), 8)
        self.assertEqual({c["dataset"] for c in cases}, {"orders", "payments"})
        for case in cases:
            self.assertTrue(case["diagnosis_keyword_groups"])
            self.assertIsInstance(case["expected_log_keywords"], list)
            self.assertNotIn("keyword_groups", case)


if __name__ == "__main__":
    unittest.main()
