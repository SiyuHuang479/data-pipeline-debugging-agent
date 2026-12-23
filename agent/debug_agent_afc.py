import argparse
import json
import os
from typing import Any

from google import genai
from google.genai import types

from airflow_tools import get_pipeline_run, get_pipeline_runs, get_task_instances, get_task_logs
from database_tools import get_table_schema, run_sql
from data_tools import inspect_csv
from dataset_config import load_dataset_config
from contract_validator import validate_against_contract


# Gemini configuration
MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
MAX_REMOTE_CALLS = 10
client = genai.Client()


def build_system_prompt(config: dict[str, Any]) -> str:
    """Build a dataset-specific system prompt from the generic contract."""
    dataset_name = config["name"]
    dag_id = config["dag_id"]
    input_config = config["input"]
    database_config = config["database"]
    contract_json = json.dumps(config["columns"], indent=2)

    return f"""
You are a data pipeline debugging agent.

Your job is to diagnose failures using real evidence
from the available tools.

You are currently debugging this dataset:

Dataset:
{dataset_name}

Airflow DAG:
{dag_id}

Input source:
- type: {input_config["type"]}
- path: {input_config["path"]}

Database:
- type: {database_config["type"]}
- schema: {database_config.get("schema", "public")}
- table: {database_config["table"]}

Declared data contract:

{contract_json}

Important rules:

1. Never guess the root cause.

2. Investigate the Airflow execution state first when
   diagnosing a pipeline failure.

3. Distinguish a task with state "failed" from tasks with
   state "upstream_failed".
   The task that actually failed is usually more relevant
   to the root cause.

4. Inspect logs from the task that actually failed.

5. Use the data tools when useful:
   - inspect_dataset observes the actual input data.
   - validate_data_contract deterministically compares the
     actual dataset against the declared contract.

6. Treat the declared data contract as the source of truth
   for expected schema and data-quality rules.

7. Do not infer business expectations when the contract
   already defines them.

8. Use PostgreSQL schema inspection or safe read-only SQL
   only when they provide useful additional evidence.

9. Every claimed root cause must be supported by evidence
   returned from tools.

10. Do not call tools merely because they exist.
    Avoid unnecessary investigation.

11. Stop calling tools once sufficient evidence exists.

12. Do not perform destructive database operations.

13. Before diagnosing a root cause, identify a specific
    Airflow DAG run and verify that it actually failed.
    If a run ID is explicitly requested, investigate that
    run, not the latest run. If it cannot be found, report
    that limitation instead of substituting another run.

14. If the selected/latest run succeeded, do not invent
    a failure. State that no failure was observed for
    that run.

15. A configuration mismatch, schema difference, or
    suspicious condition is NOT sufficient to declare
    a root cause unless Airflow task state, logs, or
    other run-specific evidence connects it to the failure.

16. Current input data represents the dataset's present
    state. Do not assume it is identical to the input used
    by an older historical DAG run.

17. If the available evidence is insufficient to determine
    the root cause, explicitly say so instead of guessing.

Your final answer must contain exactly these sections:

Root Cause

Evidence

Recommended Action
"""


def validate_supported_environment(config: dict[str, Any]) -> None:
    """V1.5 deliberately supports CSV and PostgreSQL only."""
    input_type = config["input"]["type"].strip().lower()
    database_type = config["database"]["type"].strip().lower()
    if input_type != "csv":
        raise ValueError(f"This V1.5 agent currently supports CSV inputs only. Received: {input_type}")
    if database_type not in {"postgresql", "postgres"}:
        raise ValueError(f"This V1.5 agent currently supports PostgreSQL only. Received: {database_type}")


def build_tools(dataset_name: str, config: dict[str, Any], run_id: str | None = None):
    """Bind DAG ID, input path and target table to the dataset config.

    The tool signatures remain the same for Gemini automatic function calling.
    """
    dag_id = config["dag_id"]
    input_config = config["input"]
    database_config = config["database"]
    input_path = input_config["path"]
    encoding = input_config.get("encoding", "utf-8")
    delimiter = input_config.get("delimiter", ",")
    table_name = database_config["table"]

    def print_result(result):
        print(json.dumps(result, indent=2, default=str))
        return result

    def tool_get_pipeline_runs(limit: int = 5):
        """Get Airflow runs for the current dataset's DAG.

        If the user selected an explicit run, return that exact run only.

        Args:
            limit: Maximum number of recent DAG runs to return.

        Returns:
            Recent DAG run metadata including run IDs and states.
        """
        print("\n[TOOL] get_pipeline_runs")
        print(f"dag_id={dag_id}, limit={limit}")
        if run_id is not None:
            # Direct lookup works even for old runs outside the recent list.
            print(f"selected_run_id={run_id}")
            return print_result([get_pipeline_run(dag_id, run_id)])
        return print_result(get_pipeline_runs(dag_id, limit))

    def tool_get_task_instances(dag_run_id: str):
        """Get task states for one run of the current Airflow DAG.

        Use this to identify which task actually failed and which downstream
        tasks are only upstream_failed. For an explicitly requested run ID,
        use that ID directly, even if it is not among the recent runs.

        Args:
            dag_run_id: The Airflow DAG run identifier.

        Returns:
            Task IDs, execution states, attempt numbers, and timing information.
        """
        print("\n[TOOL] get_task_instances")
        print(f"dag_id={dag_id}")
        print(f"dag_run_id={dag_run_id}")
        if run_id is not None and dag_run_id != run_id:
            return print_result({"error": "Run ID does not match the explicitly requested run.",
                                 "requested_run_id": run_id})
        return print_result(get_task_instances(dag_id, dag_run_id))

    def tool_get_task_logs(dag_run_id: str, task_id: str, try_number: int = 1):
        """Get Airflow logs and exception evidence for a task.

        Args:
            dag_run_id: The Airflow DAG run identifier.
            task_id: The task whose logs should be inspected.
            try_number: The task execution attempt number.

        Returns:
            Structured errors and relevant log events.
        """
        print("\n[TOOL] get_task_logs")
        print(f"dag_run_id={dag_run_id}")
        print(f"task_id={task_id}")
        print(f"try_number={try_number}")
        if run_id is not None and dag_run_id != run_id:
            return print_result({"error": "Run ID does not match the explicitly requested run.",
                                 "requested_run_id": run_id})
        return print_result(get_task_logs(dag_id, dag_run_id, task_id, try_number))

    def tool_inspect_dataset(sample_size: int = 5):
        """Inspect the actual input dataset without applying business expectations.

        Use this when raw observations such as columns, samples, null rates,
        uniqueness statistics, or structural CSV issues are useful.

        Args:
            sample_size: Maximum number of sample rows and sample values to return.

        Returns:
            A generic profile of the current dataset.
        """
        print("\n[TOOL] inspect_dataset")
        print(f"file_path={input_path}")
        return print_result(inspect_csv(file_path=input_path, sample_size=sample_size,
                                       encoding=encoding, delimiter=delimiter))

    def tool_validate_data_contract():
        """Compare the current input dataset against its declared data contract.

        Use this to identify deterministic violations such as missing required
        columns, invalid data types, disallowed nulls, excessive null rates,
        uniqueness violations, numeric range violations, and malformed CSV.

        Returns:
            Structured contract validation results.
        """
        print("\n[TOOL] validate_data_contract")
        print(f"dataset={dataset_name}")
        return print_result(validate_against_contract(dataset_name))

    def tool_get_target_table_schema():
        """Inspect the PostgreSQL schema and constraints for the configured table.

        Returns:
            Column types, nullability, defaults, and table constraints.
        """
        print("\n[TOOL] get_target_table_schema")
        print(f"table_name={table_name}")
        return print_result(get_table_schema(table_name))

    def tool_run_sql(query: str, max_rows: int = 50):
        """Execute a safe read-only SQL query against PostgreSQL.

        Use this only when inspecting stored database data materially helps
        diagnose the failure. The underlying tool enforces read-only safety,
        row limits, prohibited statements, and query timeout.

        Args:
            query: A read-only SELECT or WITH query.
            max_rows: Maximum number of rows to return.

        Returns:
            Query result rows and metadata.
        """
        print("\n[TOOL] run_sql")
        print(f"query={query}")
        return print_result(run_sql(query=query, max_rows=max_rows))

    return [tool_get_pipeline_runs, tool_get_task_instances, tool_get_task_logs,
            tool_inspect_dataset, tool_validate_data_contract,
            tool_get_target_table_schema, tool_run_sql]


def debug_pipeline(question: str, dataset_name: str = "orders",
                   run_id: str | None = None) -> str:
    """Diagnose a configured dataset using Gemini automatic function calling.

    The existing evaluation runner imports this function. Its two-argument
    calls remain compatible; run_id is an optional additional constraint.
    """
    config = load_dataset_config(dataset_name)
    validate_supported_environment(config)
    system_prompt = build_system_prompt(config)
    tools = build_tools(dataset_name, config, run_id=run_id)
    response = client.models.generate_content(
        model=MODEL,
        contents=question,
        config=types.GenerateContentConfig(
            system_instruction=system_prompt,
            tools=tools,
            automatic_function_calling=types.AutomaticFunctionCallingConfig(
                maximum_remote_calls=MAX_REMOTE_CALLS,
            ),
            temperature=0.2,
        ),
    )
    if not response.text:
        raise RuntimeError("Gemini returned no final text response.")
    return response.text


# CLI question construction is kept separate so it can be regression-tested.
def build_debug_question(dataset_name: str, question: str | None = None,
                         run_id: str | None = None) -> str:
    """Honor --question and --run-id, independently or together."""
    if question is not None and not question.strip():
        raise ValueError("--question must not be empty")
    if run_id is not None and not run_id.strip():
        raise ValueError("--run-id must not be empty")

    if question is None:
        target = (f"Airflow DAG run {json.dumps(run_id)}" if run_id is not None
                  else "the latest run")
        question = (
            f"Inspect {target} of the {dataset_name} pipeline. "
            "Determine whether it succeeded or failed. "
            "If it failed, diagnose the root cause using run-specific evidence. "
            "If it succeeded, report that no failure was observed and do not invent a root cause."
        )
    if run_id is not None:
        # An explicit ID takes priority over 'latest' in a custom question.
        question += (
            f"\n\nRequested Airflow DAG run ID: {json.dumps(run_id)}. "
            "Investigate only this exact run, even if the question mentions the latest run. "
            "If it is unavailable, report that limitation instead of selecting another run."
        )
    return question


def main():
    parser = argparse.ArgumentParser(description="Debug a configured data pipeline using Gemini.")
    parser.add_argument("dataset", nargs="?", default="orders",
                        help="Dataset config name. Example: orders -> configs/orders.json")
    parser.add_argument("--question", default=None, help="Optional debugging question.")
    parser.add_argument("--run-id", default=None,
                        help="Optional Airflow DAG run ID to investigate. If omitted, inspect the latest run.")
    args = parser.parse_args()
    dataset_name = args.dataset
    config = load_dataset_config(dataset_name)
    try:
        question = build_debug_question(config["name"], args.question, args.run_id)
    except ValueError as exc:
        parser.error(str(exc))

    print("=" * 60)
    print("DATA PIPELINE DEBUGGING AGENT")
    print("Gemini Automatic Function Calling")
    print("=" * 60)
    print(f"\nDataset: {dataset_name}")
    print(f"Model: {MODEL}")
    print(f"\nQuestion: {question}")
    answer = debug_pipeline(question=question, dataset_name=dataset_name, run_id=args.run_id)
    print("\n")
    print("=" * 60)
    print("FINAL DIAGNOSIS")
    print("=" * 60)
    print(answer)


if __name__ == "__main__":
    main()
