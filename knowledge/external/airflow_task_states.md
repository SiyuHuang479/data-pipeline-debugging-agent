# Airflow Task States — Debugging Reference

## Purpose

This document is a concise debugging reference for the Airflow task states most relevant to pipeline failure investigation.

It focuses on:

* `queued`
* `running`
* `success`
* `failed`
* `upstream_failed`
* `skipped`

The goal is not to provide a complete Airflow state model.

The main debugging principle is:

> Investigate the earliest task that actually failed before investigating downstream tasks that only reflect dependency failure.

---

## queued

A task in the `queued` state has been selected for execution but has not yet started running.

Conceptually:

```text
task is ready to execute
        ↓
waiting for execution resources
```

Possible reasons a task remains queued include:

* executor capacity
* worker availability
* concurrency limits
* scheduling delay
* resource constraints

A `queued` task has not necessarily encountered an application error.

Do not treat:

```text
queued
```

as equivalent to:

```text
failed
```

If a task remains queued unexpectedly, investigate scheduling and execution resources rather than immediately debugging task code.

---

## running

A task in the `running` state has started execution and has not yet reached a terminal state.

Conceptually:

```text
task execution started
        ↓
currently executing
```

A running task may eventually become:

```text
success
```

or:

```text
failed
```

A task remaining in `running` longer than expected may justify investigation into:

* long-running work
* blocked external dependency
* slow query
* unavailable external service
* worker or executor problems

However, the `running` state alone does not identify a failure.

---

## success

A task in the `success` state completed successfully according to Airflow.

Conceptually:

```text
task executed
        ↓
completed without task failure
```

A successful task is usually not the primary source of a DAG failure.

However, `success` does not always prove that the produced data is semantically correct.

For debugging pipeline failures, task state should be combined with:

* task logs
* data inspection
* validation results
* downstream behavior

---

## failed

A task in the `failed` state attempted execution and ended in failure.

Typical causes include:

* uncaught exception
* validation failure
* database error
* parsing error
* external service failure
* explicit task failure

Conceptually:

```text
task executed
        ↓
task encountered an error
        ↓
failed
```

A `failed` task is usually a strong candidate for primary investigation.

Inspect:

* task logs
* exception messages
* runtime inputs
* relevant configuration
* external dependency state

The task log should provide the direct runtime evidence for what failed.

---

## upstream_failed

A task in the `upstream_failed` state did not complete because one of its upstream dependencies failed.

Conceptually:

```text
upstream task failed
        ↓
dependency condition not satisfied
        ↓
downstream task = upstream_failed
```

This usually means the downstream task is a **consequence** of another failure.

It does not normally mean that the downstream task itself raised an exception.

---

## failed vs upstream_failed

This distinction is one of the most important Airflow debugging signals.

Consider:

```text
validate_data = failed
transform_data = upstream_failed
load_data = upstream_failed
```

The preferred investigation order is:

```text
validate_data
```

first.

Why?

Because:

```text
validate_data = failed
```

indicates that the task itself executed and failed.

Meanwhile:

```text
transform_data = upstream_failed
```

and:

```text
load_data = upstream_failed
```

indicate that those tasks were blocked by dependency failure.

The downstream states describe propagation of the failure, not necessarily additional independent errors.

---

## Failure Propagation Example

Consider this dependency chain:

```text
extract
   ↓
validate
   ↓
transform
   ↓
load
```

Suppose the observed states are:

```text
extract   = success
validate  = failed
transform = upstream_failed
load      = upstream_failed
```

A useful debugging interpretation is:

```text
extract completed successfully
        ↓
validate attempted execution and failed
        ↓
transform could not proceed
        ↓
load could not proceed
```

The primary failure is:

```text
validate
```

The Agent should inspect the validation task logs before investigating transform or load logic.

---

## Multiple Failed Tasks

Not every DAG failure contains only one directly failed task.

For example:

```text
task_a = failed
task_b = failed
task_c = upstream_failed
```

In this case, both `task_a` and `task_b` may require investigation.

The Agent should use:

* task dependencies
* task start times
* logs
* failure timestamps

to determine whether:

* the failures are independent
* one failure caused another
* both depend on the same external problem

Do not assume that every failed task represents the same root cause.

---

## skipped

A task in the `skipped` state was intentionally not executed according to workflow logic.

Possible reasons include:

* branching logic selected another path
* conditional execution
* trigger rules
* explicit skip behavior

Conceptually:

```text
workflow decision
        ↓
task not selected for execution
        ↓
skipped
```

A skipped task is not automatically a failure.

Do not classify:

```text
skipped
```

as equivalent to:

```text
failed
```

The Agent should consider the DAG's dependency and branching logic when interpreting skipped tasks.

---

## Example — Branching

Suppose:

```text
check_condition = success
path_a_task     = success
path_b_task     = skipped
```

This may be expected behavior if the workflow selected path A.

The presence of a skipped task does not necessarily indicate a pipeline problem.

---

## Task-State Investigation Priority

A useful investigation priority is:

```text
failed
        ↓
inspect direct failure logs

upstream_failed
        ↓
trace backward to failed dependency

queued / running
        ↓
inspect execution or scheduling if unexpectedly stuck

skipped
        ↓
inspect workflow logic only if unexpected

success
        ↓
usually not the primary failure source
```

This is a debugging heuristic, not a complete Airflow scheduling model.

---

## Recommended Investigation Workflow

When a DAG run is unsuccessful:

```text
inspect DAG run
        ↓
list task states
        ↓
identify tasks with state = failed
        ↓
identify downstream upstream_failed tasks
        ↓
trace dependency chain
        ↓
inspect logs of actual failed task
        ↓
investigate runtime evidence
```

Do not begin by reading logs from every downstream task.

Start with the task that directly failed.

---

## Example — Validation Failure

Observed states:

```text
extract_orders    = success
validate_orders   = failed
transform_orders  = upstream_failed
load_orders       = upstream_failed
```

Reasoning:

```text
extract completed successfully
```

```text
validate executed and failed
```

```text
transform did not execute successfully because validation failed
```

```text
load did not execute successfully because its dependency chain failed
```

Primary investigation target:

```text
validate_orders
```

The Agent should inspect the validation task log and current input data.

---

## Example — Load Failure

Observed states:

```text
extract    = success
validate   = success
transform  = success
load       = failed
```

Primary investigation target:

```text
load
```

Possible investigation areas include:

* database connectivity
* database schema
* constraint violations
* transformed data compatibility

There is no upstream dependency failure in this example.

The failure occurred during load execution.

---

## Example — Upstream Failure Is Not a Local Exception

Observed states:

```text
validate  = failed
transform = upstream_failed
```

Incorrect interpretation:

```text
transform crashed because its code is broken
```

Evidence does not support that conclusion.

Better interpretation:

```text
transform could not proceed because an upstream dependency failed
```

The Agent should inspect:

```text
validate
```

before investigating transform code.

---

## State vs Root Cause

An Airflow task state describes execution status.

It does not necessarily explain the underlying root cause.

For example:

```text
failed
```

means:

```text
the task attempted execution and did not complete successfully
```

It does not by itself tell whether the cause was:

* bad input data
* database failure
* application exception
* authentication problem
* network failure
* schema mismatch

The task log and other runtime evidence are required.

Similarly:

```text
upstream_failed
```

identifies dependency propagation, not the original root cause.

---

## Evidence-Based Reasoning

Task states should be used to determine **where to investigate first**.

A strong debugging sequence is:

```text
task state
        ↓
identify primary failing task
        ↓
task log
        ↓
runtime evidence
        ↓
configuration / contract
        ↓
relevant troubleshooting knowledge
        ↓
root cause
```

Do not treat the task state itself as a complete diagnosis.

---

## Important Cautions

### Do Not Treat upstream_failed as a Task Exception

A task with:

```text
upstream_failed
```

may never have executed its own business logic.

Do not attribute a local exception to that task unless logs or execution evidence show one.

---

### Do Not Investigate Downstream Symptoms First

If:

```text
validate = failed
transform = upstream_failed
load = upstream_failed
```

start with:

```text
validate
```

Debugging transform or load first may distract from the original failure.

---

### Do Not Treat skipped as failed

A skipped task can be expected workflow behavior.

Investigate whether the skip was expected before classifying it as a problem.

---

### Do Not Infer Root Cause From State Alone

This:

```text
task = failed
```

is not enough to conclude:

```text
database connection problem
```

or:

```text
invalid data
```

The Agent must inspect the task log and relevant runtime evidence.

---

## Compact State Reference

| State             | Meaning for Debugging           | Typical Investigation                             |
| ----------------- | ------------------------------- | ------------------------------------------------- |
| `queued`          | waiting to begin execution      | executor, workers, scheduling, concurrency        |
| `running`         | currently executing             | investigate only if unexpectedly long or stuck    |
| `success`         | task completed successfully     | usually not primary failure source                |
| `failed`          | task executed and failed        | inspect task log and runtime evidence             |
| `upstream_failed` | dependency failed first         | trace backward to upstream failed task            |
| `skipped`         | task intentionally not executed | inspect branching or workflow logic if unexpected |

---

## Core Debugging Principle

When task states look like:

```text
task_A = failed
task_B = upstream_failed
task_C = upstream_failed
```

the default investigation order should be:

```text
task_A
```

because:

```text
failed
```

usually identifies direct task failure, while:

```text
upstream_failed
```

usually identifies propagation of an upstream failure.

The central principle is:

> Use Airflow task states to locate the primary failure, then use logs and runtime evidence to determine the actual root cause.
