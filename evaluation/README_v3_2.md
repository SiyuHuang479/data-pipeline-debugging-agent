# V3.2 — Paired engine evaluation

Run only against the local demo stack. This benchmark temporarily installs incident
CSVs at the configured input path and triggers Airflow. Stop concurrent pipeline
or evaluation jobs. The inherited harness restores the healthy fixture in finally.

## Commands (from repo root)

```bash
python -m unittest discover -s tests -v
python evaluation/run_engine_comparison.py --validate-only
python evaluation/run_engine_comparison.py --case duplicate_rows --output evaluation/engine_smoke_results.json
python evaluation/run_engine_comparison.py --output evaluation/engine_comparison_results.json
```

RAG defaults to on for both engines. Use `--no-rag` to disable it on both.
Select several cases with repeated `--case`. Use `--engine afc` or
`--engine manual` for a single engine. The 65-second default cooldown reduces
shared Gemini quota interference; change with `--cooldown-seconds` if appropriate.
Cooldown is excluded from diagnosis latency.

## Rubric and interpretation

- PASS = correct root-cause keyword groups **in the root-cause section** AND
  actual failed-task log observations with the expected symptoms for this run.
- FAIL = completed response that does not satisfy the rubric.
- ERROR = environment, API, execution or output-validation failure.
- Detail coverage is independent of PASS/FAIL. For example, identifying a
  duplicate order_id is correct even if logs omit its value (1003).
- Completion and pass rate across all runs include errors. Completed-case
  accuracy excludes errors. Paired comparison uses only identical run IDs
  where both engines completed.
- Tool executions count observed Python tool invocations including failures,
  not backend HTTP requests. AFC's internal model retry/request counts are
  not exposed by this adapter, so those fields are null, not zero.
- This is a deterministic proxy, not a semantic correctness/entailment judge.
  A valid diagnosis can still miss a synonym or be penalized for not fetching
  failed-task logs; keyword matches cannot rule out contradictions. Review
  failures and any unsupported claims manually before reporting results.
- Both engines share model, tools, dataset contract, question, fixture and RAG
  condition; their orchestration policies, prompts and response formats differ
  by design. This compares complete systems, not an isolated loop-only ablation.
- Raw observation traces can contain sensitive data. Keep real-data traces
  private. Results in this project should use only synthetic incidents.

The previous V2 and V3.1 evaluation runners and their labels/results are unchanged.
