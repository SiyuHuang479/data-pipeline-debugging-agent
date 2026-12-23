# Data Pipeline Debugging Agent

An ongoing project exploring how an LLM agent can diagnose failed data pipelines using execution logs, dataset contracts, database evidence, and retrieved troubleshooting knowledge.

The prototype uses Gemini tool calling to investigate Airflow pipelines and produce a diagnosis with **Root Cause**, **Evidence**, and **Recommended Action**. Orders and payments pipelines provide controlled examples of schema drift, invalid values, duplicate records, and database failures.

## How It Works

```mermaid
flowchart TD
    A["Debugging question + dataset configuration"] --> B["Gemini debugging agent"]
    B --> C["Airflow runs, task states, and logs"]
    B --> D["CSV inspection and contract validation"]
    B --> E["PostgreSQL schema and read-only SQL"]
    C --> F["Evidence-backed diagnosis"]
    D --> F
    E --> F
    G["Runbooks, references, and historical incidents"] --> H["Semantic knowledge retrieval"]
    B <--> H
```

The agent distinguishes failed tasks from downstream tasks marked `upstream_failed`, checks observed input against the configured contract, and uses database inspection where needed. Its SQL tool uses a read-only database session. It recommends actions rather than automatically repairing the pipeline. When knowledge retrieval is enabled, the agent can search its local knowledge index for troubleshooting guidance and cite retrieved chunk IDs. Retrieved knowledge is not evidence of the current run; runtime observations and the configured contract remain authoritative.

## Current Progress

| Component | Status |
| --- | --- |
| Airflow and PostgreSQL demo environment | Implemented |
| Orders and payments demonstration DAGs | Implemented |
| Dataset configuration and contract validation | Implemented |
| Gemini automatic function-calling diagnosis | Implemented |
| Controlled incident evaluation harness | Implemented; small saved test runs available |
| Knowledge document chunking and embedding index | Implemented prototype |
| Semantic knowledge search | Implemented; standalone evaluation available |
| Knowledge search integrated into the main diagnosis agent | Implemented; offline integration tests available |
| Paired end-to-end diagnosis evaluation (RAG on/off) | Implemented; live benchmark results pending |

The main entry point is `agent/debug_agent_afc.py`. An earlier manual tool-calling loop remains in `agent/debug_agent.py`.

## Preliminary Evaluation

Saved local results cover small sets of controlled incidents:

| Dataset | Saved outcome | Interpretation |
| --- | --- | --- |
| Orders | 3 of 4 cases passed | One case was interrupted by a Gemini API quota error. |
| Payments | 4 of 4 cases passed | All four saved cases passed the configured keyword checks. |

The evaluator checks whether the diagnosis contains required keyword groups. These results are smoke-test evidence, not a general measure of root-cause accuracy or production reliability. The saved runs do not establish the benefit of knowledge retrieval.

## Repository Guide

| Path | Purpose |
| --- | --- |
| `agent/` | Agent loops, Airflow/database/data tools, contracts, and retrieval prototypes |
| `configs/` | Dataset-specific contracts and pipeline settings |
| `dags/` | Orders and payments demonstration pipelines |
| `data/` | Demo inputs, incident fixtures, and intermediate data |
| `evaluation/` | Incident cases, evaluation runner, and saved results |
| `knowledge/` | Runbooks, concepts, technical references, and historical incidents |
| `knowledge_index/` | Generated embeddings and chunk metadata |
| `docker-compose*.yaml` | Local Airflow and PostgreSQL services |
| `config/` | Local Airflow configuration |

## Running a Diagnosis

This is a development prototype rather than a one-command installation. It requires a running Docker Compose environment, registered demo DAGs, suitable database tables and input files, and authenticated access to Airflow and Gemini.

The host-side agent uses Python 3.10+ with `google-genai` and `psycopg2`; the retrieval tools also use NumPy. A pinned dependency manifest is available in `requirements.txt`.

Set credentials in your shell or a local secrets manager:

```bash
export GEMINI_API_KEY="your_gemini_api_key"
export AIRFLOW_API_URL="http://localhost:8080"
export AIRFLOW_USERNAME="your_airflow_username"
export AIRFLOW_PASSWORD="your_airflow_password"
```

Alternatively, set `AIRFLOW_TOKEN` for Airflow authentication. Set `ORDERS_DB_HOST`, `ORDERS_DB_PORT`, `ORDERS_DB_NAME`, `ORDERS_DB_USER`, and `ORDERS_DB_PASSWORD` to match your database. These database environment-variable names are currently shared by the demo datasets.

`GEMINI_MODEL` can override the model configured in the agent; use a model available to your account. The Python agent does not automatically load `.env`, so export the variables in the shell that launches it.

From the repository root, with the demo services already configured:

```bash
python agent/debug_agent_afc.py orders
python agent/debug_agent_afc.py payments
python agent/debug_agent_afc.py orders --question "Why did the latest pipeline run fail?"
```

Use `--run-id` to investigate a specific Airflow run. Knowledge retrieval is enabled by default. To compare against the original runtime-only agent, use:

```bash
python agent/debug_agent_afc.py orders --no-rag
```

The RAG tool returns at most five chunks with source metadata and citation IDs such as `[KB:chunk_...]`. The agent may skip retrieval if runtime evidence is sufficient. Retrieval failures are reported to the agent so it can continue using runtime evidence. The existing embedding index needs no rebuild for this integration.

## Evaluation

Run offline regression and RAG integration tests:

```bash
python -m unittest discover -s tests -v
```

With the demo environment running, try a paired end-to-end smoke test:

```bash
python evaluation/run_evaluation.py --rag-mode both --case payments_bad_payment_time --output evaluation/rag_smoke_results.json
```

Run all configured cases with both variants:

```bash
python evaluation/run_evaluation.py --rag-mode both
```

Both variants investigate the same verified DAG run before the healthy fixture is restored. The comparison excludes cases that did not complete in both modes, records retrieval queries and chunk provenance, and checks whether cited chunk IDs were actually retrieved. The default evaluator mode is `off` to avoid doubling API calls unexpectedly; use `--rag-mode on` to run only the knowledge-augmented agent. New results are stored separately from the older `results.json` and standalone `retrieval_results.json`. The grader remains a keyword smoke test; inspect diagnoses and citation support manually before drawing conclusions.

The evaluation runner is different from a diagnosis command: it replaces demo input files, triggers DAG runs, calls Gemini, and writes evaluation outputs. Run it only in a dedicated test environment. Embedding-index generation also makes API calls.

## V3.1: Manual Orchestration and Reliability

The original Gemini AFC entry point remains available as the V2 baseline.
The new manual engine reuses the same read-only tools and knowledge index.
It explicitly dispatches function calls, caches repeated identical requests,
limits investigation to eight model steps and twelve tool requests, and
records live state transitions and structured observations. It budgets
generation attempts at 12 per 65 seconds per benchmark process by default
(`GEMINI_GENERATION_RPM` overrides the count), retries transient generation
errors up to three attempts, and preserves prior tool results across retries.

A separate tool-free request produces a Pydantic-validated JSON diagnosis
with status, root cause, runtime evidence references, knowledge guidance,
recommended actions, and limitations. Citation checks validate IDs, not
semantic entailment. Generation attempt counts are application-level;
embedding calls have their own existing retry policy.

Run the offline checks and a single controlled incident with the demo
environment and API credentials already configured:

```bash
python -m unittest discover -s tests -v
python evaluation/run_manual_evaluation.py --case duplicate_rows --output evaluation/manual_smoke_results.json
```

The original fixture verification and restoration logic is reused, and
the manual evaluator checkpoints after each case. Once smoke-tested, run
`python evaluation/run_manual_evaluation.py` for all configured cases or
add `--no-rag` for its runtime-only variant. The manual grader reuses the
keyword groups, excludes general knowledge guidance from grading, and
requires diagnosed status. These rules are not perfectly identical to the
older AFC text-only grader, so do not directly compare reported accuracies
without a common rubric.

For read-only diagnosis of a known run:
```bash
python agent/debug_agent_manual.py orders --run-id YOUR_RUN_ID
```

JSON reports store observed data and tool arguments. Keep them local if they
contain non-synthetic data or sensitive logs. This is a reliability foundation;
live integration, a common AFC/manual evaluation rubric, LangGraph
orchestration, and the UI remain subsequent milestones.

## Next Steps

- Run paired RAG-enabled and runtime-only evaluations to check whether knowledge improves diagnosis.
- Improve Agent reliability, structured outputs, and orchestration before adding human-approved remediation.
- Expand incident coverage and use stronger evaluation than keyword matching.
- Improve setup reproducibility and separate deployment secrets from tracked configuration.

## Scope and Security

This project investigates diagnosis in a controlled local environment. It does not demonstrate production-ready remediation or reliable diagnosis across arbitrary pipelines.

Tool observations, including logs and data samples, may be sent to Gemini. Use synthetic or approved data and review what the tools expose before connecting real systems.

Keep API keys, Airflow signing secrets, database credentials, and private logs out of Git. The current deployment configuration still needs a security cleanup before public release; `.env` being ignored does not protect secrets copied into tracked files. Rotate any exposed credentials and remove sensitive values from both current files and Git history where necessary.

