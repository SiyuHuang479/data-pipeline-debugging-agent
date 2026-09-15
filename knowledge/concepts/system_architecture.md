# Data Pipeline Debugging Agent — System Architecture

## Purpose

This document describes the stable conceptual architecture of the Data Pipeline Debugging Agent.

It explains:

* the general pipeline structure
* the categories of evidence available to the Agent
* the role of dataset configuration and contracts
* the role of knowledge retrieval
* how runtime evidence, configuration, and retrieved knowledge contribute to diagnosis

This document does not define deployment-specific values such as:

* database hostnames
* ports
* credentials
* Docker service names
* machine-specific paths
* Airflow API endpoints

Those values belong to the current environment configuration.

---

## General Data Pipeline Pattern

The current demo pipelines follow a common structure:

```text
input
  ↓
extract
  ↓
validate
  ↓
transform
  ↓
load
  ↓
database
```

The specific dataset may differ, but the debugging pattern remains similar.

Examples of current datasets include:

```text
orders
payments
```

These are examples of the architecture, not special cases built into the Agent.

The Agent should reason about pipeline stages generically rather than hard-coding dataset-specific business fields.

---

## Pipeline Stages

### Input

The pipeline begins with source data.

The current demos use file-based input, but the architectural role is generic:

```text
source data
        ↓
pipeline
```

Debugging questions may include:

* Did the expected input arrive?
* Is the input readable?
* Does the current input match the declared contract?
* Does the input contain malformed or unexpected records?

The current contents of the input are runtime evidence.

---

### Extract

The extract stage reads or ingests source data.

Failures at this stage may indicate:

* missing input
* unreadable input
* parsing failure
* incorrect source path
* source availability problem

The exact source location is dataset-specific configuration and should not be stored as general Knowledge Base content.

---

### Validate

The validation stage checks whether observed data satisfies declared expectations.

Examples of validations include:

* required columns
* datatype expectations
* null thresholds
* uniqueness requirements
* accepted formats
* business constraints

Validation answers:

```text
Does the current data satisfy the declared contract?
```

The validation result is runtime evidence.

The validation rules themselves belong to the dataset contract or configuration.

---

### Transform

The transform stage converts valid input into the representation needed by downstream systems.

Possible operations include:

* parsing
* type conversion
* normalization
* derived fields
* filtering
* joins
* aggregation

A transformation failure may indicate:

* malformed input that passed earlier validation
* outdated transformation assumptions
* schema evolution
* transformation logic error
* unexpected edge cases

Debugging should distinguish between invalid source data and errors introduced during transformation.

---

### Load

The load stage writes processed data into a downstream system such as PostgreSQL.

Failures may involve:

* database connectivity
* authentication
* database schema mismatch
* constraint violations
* invalid transformed values
* database availability

The database connection configuration and current table schema are runtime or environment context, not stable Knowledge Base facts.

---

## Debugging Agent

The Data Pipeline Debugging Agent investigates failed pipeline runs.

The Agent does not rely only on language-model reasoning.

Its diagnosis should be grounded in evidence gathered through tools.

A simplified investigation pattern is:

```text
failed pipeline run
        ↓
inspect runtime evidence
        ↓
identify relevant configuration
        ↓
retrieve knowledge when useful
        ↓
reason over evidence
        ↓
produce diagnosis
```

The final response uses:

```text
Root Cause

Evidence

Recommended Action
```

The Agent should only state a root cause as confidently as the available evidence allows.

---

## Evidence Sources

The Agent can gather evidence from several categories of tools.

---

## Airflow Tools

Airflow tools provide evidence about pipeline execution.

They may allow the Agent to inspect:

* DAG runs
* task states
* task execution status
* task logs

These tools answer questions such as:

```text
Which DAG run failed?
```

```text
Which task actually failed?
```

```text
Which downstream tasks were blocked by the failure?
```

```text
What exception or validation message appeared in the logs?
```

Airflow state and log information represents runtime evidence.

It describes what happened in the current pipeline run.

---

## Data Inspection Tools

Data tools inspect the current input dataset.

They may provide information such as:

* current columns
* row count
* observed datatypes
* null counts
* null rates
* uniqueness statistics
* representative values
* malformed records

These tools answer:

```text
What does the current data actually look like?
```

This information is runtime evidence.

It should not be replaced by assumptions from historical incidents or general documentation.

---

## Data Profiling

Generic data profiling summarizes characteristics of the current dataset.

Useful profiling signals may include:

```text
row count
column count
observed types
null statistics
uniqueness statistics
basic value distributions
```

Profiling is useful for investigating:

* null spikes
* duplicate identifiers
* type changes
* unexpected values
* widespread versus isolated failures

Profiling results are specific to the current run and therefore belong to runtime evidence.

---

## Dataset Contract Validation

The Agent can compare observed data against a declared dataset contract.

A contract may define expectations such as:

* required columns
* expected types
* nullability
* null thresholds
* uniqueness requirements
* accepted formats
* other dataset-specific constraints

Conceptually:

```text
actual data
        +
declared contract
        ↓
validation result
```

The contract answers:

```text
What is this dataset currently expected to look like?
```

The contract is configuration.

It is not general Knowledge Base content.

---

## Database Tools

Database tools provide evidence about the current downstream database.

They may allow the Agent to:

* inspect table schema
* inspect columns and types
* execute read-only SQL
* inspect stored data
* verify database-side conditions

These tools can answer questions such as:

```text
Does the target table contain the expected columns?
```

```text
Does the database type match the transformed data?
```

```text
Were duplicate records already loaded?
```

```text
Does the database contain the expected rows?
```

Database inspection results are runtime evidence.

---

## Read-Only SQL

Read-only SQL allows the Agent to investigate database state without modifying data.

Useful investigation patterns include:

* counting rows
* checking duplicates
* measuring null frequency
* inspecting representative values
* validating whether records were loaded
* comparing database contents with pipeline expectations

The Agent should use SQL as an evidence-gathering mechanism.

It should not infer current database contents from the Knowledge Base.

---

## Knowledge Retrieval

V2 adds knowledge retrieval as another Agent tool.

Knowledge retrieval provides reusable context that helps interpret runtime evidence.

The Knowledge Base may contain:

* troubleshooting runbooks
* stable system concepts
* external technical references
* historical incidents

Knowledge retrieval answers questions such as:

```text
What does this kind of failure usually mean?
```

```text
What should be investigated next?
```

```text
What root-cause categories are common for this symptom?
```

```text
Have similar incidents occurred before?
```

Knowledge retrieval does not replace runtime inspection.

---

## Knowledge Retrieval Is a Tool, Not the Source of Truth

The Agent should not begin with a retrieved document and force the current incident to match it.

A better reasoning sequence is:

```text
inspect current evidence
        ↓
identify uncertainty or missing context
        ↓
retrieve relevant knowledge
        ↓
use knowledge to interpret evidence
        ↓
return to runtime evidence when necessary
```

Retrieved knowledge may suggest hypotheses.

Runtime evidence must confirm or reject them.

---

## Runtime Evidence

Runtime Evidence answers:

> What is happening in this specific pipeline run right now?

Examples include:

* current DAG state
* current task states
* current task logs
* current input data
* current data profile
* current database schema
* current SQL query results

Runtime evidence is specific to the current execution.

It should come from tools.

---

## Configuration and Contracts

Configuration answers:

> What does this dataset or deployment currently expect?

Dataset-specific configuration may include:

* input location
* expected columns
* expected datatypes
* null thresholds
* uniqueness rules
* target table
* DAG identifier

Deployment-specific configuration may include:

* database hostname
* database port
* service names
* API addresses
* credentials
* environment-specific paths

Configuration should come from:

```text
dataset config
environment variables
deployment configuration
service configuration
other environment-context sources
```

Configuration should not be replaced by general Knowledge Base documents.

---

## Knowledge Base

The Knowledge Base answers:

> How should this type of system behavior or failure generally be understood?

Examples include:

* how PostgreSQL connection failures are investigated
* how schema drift should be interpreted
* how data-quality incidents are investigated
* what Airflow task states mean
* common failure patterns from historical incidents

Knowledge is reusable across datasets and deployments.

---

## Historical Incidents

Historical incidents represent prior experience.

They may contain concrete facts from a past incident, including:

* previous symptoms
* previous evidence
* previous root cause
* previous environment conditions
* previous resolution

These facts are useful because they reveal recurring failure patterns.

However:

```text
historical configuration
≠
current configuration
```

Historical incidents provide precedent, not current state.

For example, a historical incident may show:

```text
a container attempted to use a host-side database address
```

The reusable lesson is:

```text
host-side and container-side database addresses may differ
```

The historical hostname or port must not be assumed to apply to the current deployment.

---

## Core Conceptual Separation

The Agent should maintain the following separation:

```text
Runtime Evidence
= what is happening now
```

```text
Configuration / Contract
= what this dataset or environment expects
```

```text
Knowledge Base
= stable information that helps interpret evidence
```

These information sources have different roles.

They should not be merged into a single source of truth.

---

## Diagnosis Model

A diagnosis may combine three categories of information:

```text
runtime evidence
        +
relevant configuration
        +
retrieved knowledge
        ↓
diagnosis
```

Each category contributes something different.

### Runtime Evidence

Provides facts such as:

```text
validate task failed
```

```text
a required column is absent
```

```text
database connection was refused
```

### Configuration

Provides expectations such as:

```text
this column is required
```

```text
this field is expected to be unique
```

```text
this is the current configured database endpoint
```

### Retrieved Knowledge

Provides interpretation such as:

```text
missing required columns may indicate schema drift
```

```text
connection refusal should be investigated before authentication
```

```text
duplicate identifiers may result from retries or repeated ingestion
```

The final diagnosis should connect these layers explicitly.

---

## Example Reasoning Pattern — Data Validation Failure

Suppose runtime tools show:

```text
validate task = failed
```

and profiling shows:

```text
one expected column is absent
```

while the dataset contract shows:

```text
the column is required
```

Relevant retrieved knowledge may explain:

```text
missing required columns are a common schema-drift symptom
```

The Agent may conclude:

```text
The current input violates the declared schema because a required column is missing.
```

Further evidence is still required to determine whether:

* the producer changed accidentally
* the contract is outdated
* the wrong dataset was supplied
* an intentional schema migration is incomplete

The runbook helps identify the next investigation steps but does not replace evidence.

---

## Example Reasoning Pattern — Database Connection Failure

Suppose runtime logs show:

```text
connection refused
```

Environment configuration provides the current database address.

Retrieved connection troubleshooting knowledge may explain that connection refusal commonly indicates:

* unavailable service
* incorrect host or port
* network-context mismatch

The Agent should investigate those possibilities using runtime evidence.

It should not conclude:

```text
wrong password
```

unless an authentication error supports that diagnosis.

---

## Example Reasoning Pattern — Duplicate Data

Suppose data profiling shows:

```text
duplicate values exist in a field expected to be unique
```

and the contract confirms:

```text
uniqueness is required
```

Retrieved data-quality knowledge may suggest possible categories such as:

* retries
* repeated ingestion
* duplicate generation
* failed deduplication

These categories are hypotheses.

Additional inspection is needed to determine which one applies to the current incident.

---

## Evidence Before Knowledge

Knowledge retrieval should support reasoning, not dominate it.

Prefer:

```text
runtime evidence
        ↓
retrieve relevant knowledge
        ↓
investigate suggested possibilities
        ↓
evidence-backed conclusion
```

Avoid:

```text
retrieve historical incident
        ↓
assume current incident has same root cause
```

Similarity is useful for hypothesis generation.

It is not proof.

---

## Root Cause

The `Root Cause` section should describe the strongest causal explanation supported by evidence.

A good root cause is specific enough to explain the failure.

For example:

```text
The input dataset no longer contains a column required by the current contract.
```

This is stronger than:

```text
The data is bad.
```

But if the upstream cause is not yet proven, the Agent should not overstate it.

For example, avoid claiming:

```text
The producer deployment removed the column.
```

unless runtime or historical evidence supports that conclusion.

---

## Evidence

The `Evidence` section should contain concrete facts collected from tools.

Examples include:

* exact task state
* relevant log message
* observed input schema
* data profile result
* contract mismatch
* database schema result
* SQL result

Evidence should describe the current incident.

General runbook knowledge should not be presented as if it were runtime evidence.

---

## Recommended Action

The `Recommended Action` should follow from the diagnosis.

A recommendation may involve:

* inspecting another evidence source
* fixing upstream data generation
* correcting transformation logic
* updating a contract after confirming an intentional change
* repairing database connectivity
* completing a schema migration

Recommendations should distinguish:

```text
what is already known
```

from:

```text
what should be investigated next
```

When the root cause is uncertain, recommend the next evidence-gathering step rather than pretending the diagnosis is complete.

---

## Config-Driven Design

The Agent core should remain dataset-agnostic.

Dataset-specific details should be supplied through configuration.

The Agent should not hard-code business fields such as:

```text
customer_id
payment_time
order_amount
```

as universally meaningful concepts.

Instead, the architecture should support:

```text
dataset configuration
        ↓
generic validation and inspection tools
        ↓
generic debugging Agent
```

This allows the same Agent logic to operate across multiple datasets.

---

## Dataset Generalization

The architecture should remain valid when a new dataset is added.

A new dataset should primarily require:

```text
new dataset configuration
+
appropriate pipeline
```

rather than:

```text
new hard-coded debugging logic
```

The Knowledge Base should also remain reusable.

For example:

```text
schema drift
```

is a general failure pattern.

It should not require a separate schema-drift runbook for every dataset.

---

## Knowledge Base Design Principle

Stable knowledge belongs in RAG when it remains useful across multiple runs, datasets, or deployments.

Examples:

```text
how to interpret Airflow task states
```

```text
how to investigate PostgreSQL connection failures
```

```text
how to reason about schema drift
```

```text
how to investigate data-quality violations
```

Information that is only true for one current deployment usually belongs elsewhere.

Examples:

```text
current database hostname
```

```text
current database port
```

```text
current credentials
```

```text
current CSV path
```

```text
current target table
```

---

## Knowledge Does Not Replace Configuration

A Knowledge Base document may say:

```text
Container-to-container database communication often uses a service-visible address.
```

It should not say:

```text
Always connect to database-service:5432.
```

The first statement is stable engineering knowledge.

The second is deployment-specific configuration.

Similarly, a schema-drift document may say:

```text
Compare observed columns against the declared contract.
```

It should not define the columns for a specific dataset.

The contract provides those values.

---

## Knowledge Does Not Replace Runtime State

A historical incident may say:

```text
A previous pipeline failure was caused by duplicate records from an upstream retry.
```

That does not prove that a current duplicate incident has the same cause.

Current runtime tools must inspect the current data and pipeline state.

The correct relationship is:

```text
historical incident
        ↓
possible hypothesis
        ↓
runtime investigation
        ↓
confirm or reject
```

---

## System Reasoning Model

A useful mental model for the Agent is:

```text
What happened?
→ runtime evidence

What was expected?
→ configuration / contract

What does this pattern usually mean?
→ Knowledge Base

What explanation best fits all three?
→ diagnosis
```

This separation improves both generalization and reliability.

---

## Architectural Invariants

The following principles should remain true across datasets and deployments.

### Runtime Evidence Must Come From Runtime Tools

Do not use documentation or historical incidents as substitutes for current evidence.

### Dataset Expectations Must Come From Configuration

Do not hard-code expected business fields into the Agent or general runbooks.

### Deployment Values Must Come From the Current Environment

Do not infer current addresses, ports, or credentials from historical examples.

### Retrieved Knowledge Provides Interpretation

Knowledge should help explain symptoms, organize hypotheses, and suggest investigation steps.

### Root Cause Must Be Evidence-Based

Retrieved knowledge alone should not be treated as proof of a current root cause.

---

## Summary

The Data Pipeline Debugging Agent combines several distinct information sources:

```text
Airflow tools
        ↓
execution evidence

data tools
        ↓
current data evidence

dataset contract
        ↓
expected data behavior

database tools
        ↓
downstream state

knowledge retrieval
        ↓
general troubleshooting context
```

These sources contribute to a final diagnosis:

```text
runtime evidence
+
configuration / contract
+
relevant retrieved knowledge
        ↓
Root Cause
Evidence
Recommended Action
```

The central architectural principle is:

> Runtime tools describe what is happening now, configuration describes what the current system expects, and the Knowledge Base provides stable knowledge for interpreting those facts.
