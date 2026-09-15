# Schema Drift Runbook

## Purpose

Use this runbook when a pipeline fails because the structure or representation of incoming data no longer matches the declared data contract, downstream transformation logic, or target database schema.

Schema drift commonly appears when an upstream producer changes data shape or representation without all downstream systems changing at the same time.

This runbook provides general troubleshooting guidance. Dataset-specific schemas, expected columns, expected types, and target tables must come from the current dataset contract or configuration.

---

## What Schema Drift Means

Schema drift is a mismatch between schemas that are expected to remain compatible.

Common forms include:

* required column missing
* unexpected new column
* renamed column
* datatype change
* nullability change
* identifier representation change
* date or timestamp format change
* numeric format change
* source schema diverging from the declared contract
* source schema diverging from the downstream database schema
* database schema diverging from pipeline expectations

Schema drift may be accidental or intentional.

A mismatch does **not** automatically mean the incoming data is wrong.

The key question is:

```text
Was the schema change unintended?

or

Was this an intentional schema evolution?
```

The correct remediation depends on that distinction.

---

## Typical Symptoms

### Missing Required Column

Typical validation errors include:

```text
missing required column
```

or:

```text
expected column not found
```

Possible causes include:

* upstream producer stopped emitting the field
* upstream field was renamed
* incorrect source file was provided
* data contract is outdated
* upstream schema migration was incomplete

---

### Unexpected New Column

A source may begin emitting a field that is not present in the declared contract.

Possible causes include:

* intentional upstream schema evolution
* producer deployment introduced a new field
* wrong dataset or file version
* contract was not updated

An additional column is not always harmful.

Determine whether downstream systems:

* ignore unknown fields safely
* require strict schema equality
* need the new field
* must update storage or transformation logic

---

### Datatype Change

Typical errors include:

```text
expected integer but received string
```

```text
cannot cast value to numeric type
```

```text
invalid input syntax for type integer
```

Datatype drift may occur even when the logical value has not changed.

For example, an identifier may change from:

```text
12345
```

to:

```text
ID-12345
```

This is not merely a casting failure. It may indicate that the producer has changed the semantic representation of the field.

Investigate whether the change is:

* accidental formatting
* intentional representation change
* inconsistent records
* incorrect contract assumptions

---

### Nullability Change

A field previously expected to be populated may begin containing null values.

Possible causes include:

* upstream source stopped providing the field
* field became optional
* transformation logic changed
* incomplete records are entering the pipeline
* contract requirements changed

A nullability mismatch overlaps with data-quality failures.

Use schema reasoning to determine whether nulls are now structurally allowed. Use data-quality investigation to determine how often they occur and which records are affected.

---

### Format Change

A value may retain the same logical meaning but change representation.

Examples include:

```text
2026-09-15
```

changing to:

```text
09/15/2026
```

or:

```text
2026-09-15T13:30:00Z
```

changing to another timestamp representation.

Possible causes include:

* serialization changes
* localization changes
* producer library changes
* schema evolution
* malformed upstream data

A format change may cause parsing failures even when the underlying logical type appears unchanged.

---

### Database Schema Incompatibility

Typical errors include:

```text
column does not exist
```

```text
invalid input syntax for type ...
```

```text
value too long for type ...
```

```text
cannot insert value into target column
```

Possible causes include:

* input schema changed while database schema did not
* database migration was not applied
* downstream pipeline code changed before the database
* database schema changed while the pipeline still expects the old structure
* coordinated migration was incomplete

---

## Schema Relationships

A pipeline may involve several different schemas.

```text
source data schema
        ↓
declared data contract
        ↓
transformation expectations
        ↓
target database schema
```

These schemas should not be assumed to be identical.

For example:

* the source may contain fields that are not stored
* transformations may convert source types
* the database may use different physical representations
* contracts may validate only selected fields

The investigation should identify **which two expectations diverged** rather than treating all schema mismatches as the same problem.

---

## Common Root-Cause Categories

### Upstream Producer Changed Unexpectedly

The producer changed the structure or representation of data without a coordinated downstream update.

Examples include:

* removing a required field
* renaming a field
* changing identifier representation
* changing numeric values to strings
* changing timestamp format

Evidence may include:

* recent data differs from previous valid data
* declared contract still describes the old structure
* downstream systems have not changed
* failures begin after an upstream deployment or source change

Recommended response:

* restore the expected upstream representation when the change was unintended
* coordinate a schema migration when the change was intentional

---

### Data Contract Is Outdated

The source data may have changed intentionally, but the declared contract still describes an older schema.

Evidence may include:

* producer documentation or intended behavior confirms the new schema
* multiple current records consistently use the new representation
* downstream systems are expected to support the new format
* only validation rules still describe the old format

Recommended response:

* confirm the intended schema
* update the contract
* update downstream components if required
* validate the migration across the full pipeline

Do not update the contract merely because validation currently fails.

---

### Database Schema Is Outdated

The application and source may expect a new schema while the database still uses an older structure.

Evidence may include:

* transformation output matches the intended new schema
* target table lacks a required column
* target column type is incompatible
* expected migration was not applied

Recommended response:

* confirm the intended target schema
* apply the required database migration through the normal migration process
* verify compatibility before rerunning the pipeline

---

### Downstream Code Is Outdated

The contract or upstream producer may have changed correctly, while pipeline transformation or loading logic still assumes the previous schema.

Examples include:

* transformation code references a removed field
* parser expects an obsolete datatype
* loading code uses an old column mapping

Recommended response:

* update downstream logic to the intended schema
* verify contract and database compatibility
* test the migration using representative data

---

### Coordinated Schema Migration Was Incomplete

Intentional schema evolution often requires multiple components to change together.

Potential components include:

```text
producer
contract
validation
transformation
database schema
downstream consumers
```

A partial migration can create schema drift even when each individual change is valid.

Evidence may include:

* some components expect the old schema
* others expect the new schema
* errors begin during a deployment transition
* different environments use different schema versions

Recommended response:

* identify which migration steps completed
* identify which components remain on the old schema
* complete or safely roll back the coordinated migration

---

### Wrong Dataset or File Version

The pipeline may receive structurally valid data that belongs to a different dataset, version, or export format.

Possible evidence includes:

* expected columns are entirely absent
* many unexpected fields appear
* field names belong to another known source
* schema differs substantially rather than by a single evolution

Recommended response:

* verify input source and file identity
* confirm the correct dataset configuration
* correct upstream routing or file selection

---

## Investigation Workflow

Use the following sequence.

```text
identify the actual failed task
        ↓
inspect the original error
        ↓
inspect the current input schema
        ↓
retrieve the declared data contract
        ↓
compare actual schema with expected schema
        ↓
inspect transformation expectations if relevant
        ↓
inspect downstream database schema if relevant
        ↓
identify where schemas diverged
        ↓
determine whether the change was intentional
        ↓
select remediation based on intended schema
```

---

## Step 1 — Identify the Actual Failure

Start with the task that actually failed.

For example:

```text
validate_data = failed
transform_data = upstream_failed
load_data = upstream_failed
```

The validation task is the primary failure.

Downstream tasks may never have processed the changed schema.

Do not diagnose database schema drift from a database task that never ran.

---

## Step 2 — Inspect the Original Error

Extract the exact mismatch from logs when possible.

Examples:

```text
missing required column
```

```text
expected integer but received string
```

```text
column does not exist
```

```text
invalid timestamp format
```

The error identifies the symptom but may not identify which system is wrong.

---

## Step 3 — Inspect the Current Input Schema

Inspect the data actually received by the failed run.

Relevant observations include:

* current column names
* observed datatypes
* nullability
* value formats
* representative values
* whether all rows use the same representation

This is runtime evidence.

Do not infer the current input schema from the Knowledge Base.

---

## Step 4 — Retrieve the Declared Contract

Retrieve the current dataset-specific contract or configuration.

Relevant expectations may include:

* required columns
* expected datatypes
* nullability
* uniqueness constraints
* accepted formats

The contract represents what the pipeline currently expects.

It does not automatically prove what the source **should** produce.

---

## Step 5 — Compare Actual and Expected Schema

Identify the exact divergence.

Examples:

```text
Expected:
customer_id = integer

Observed:
customer_id = prefixed string
```

or:

```text
Expected columns:
A, B, C

Observed columns:
A, B
```

Keep the comparison concrete.

Avoid vague diagnoses such as:

```text
schema problem
```

when the actual mismatch can be described precisely.

---

## Step 6 — Inspect Downstream Schema When Relevant

If validation succeeds but transformation or loading fails, inspect downstream expectations.

Relevant evidence may include:

* transformation code expectations
* output column names
* target table columns
* database column types
* database nullability constraints

Example:

```text
Source:
identifier = string

Contract:
identifier = string

Database:
identifier = integer
```

In this case, the divergence is between the pipeline contract and the target database schema rather than between source and contract.

---

## Step 7 — Identify Where the Schemas Diverged

Classify the mismatch between specific components.

Examples:

```text
source ≠ contract
```

```text
contract ≠ transformation expectation
```

```text
transformation output ≠ database schema
```

```text
producer changed but downstream stack remained unchanged
```

This distinction is necessary for choosing the correct owner and remediation.

---

## Step 8 — Determine Whether the Change Was Intentional

This is a critical decision.

Ask:

* Did the upstream producer intentionally introduce the change?
* Was there a planned schema migration?
* Does current documentation or configuration describe the new format?
* Are all new records using the new representation consistently?
* Did only a small number of malformed records change?
* Should downstream consumers now support the new schema?

Possible outcomes:

### Accidental Change

The producer no longer matches the intended contract.

Recommended direction:

```text
fix upstream producer
```

### Intentional Schema Evolution

The intended contract changed, but downstream components are not fully migrated.

Recommended direction may include:

```text
update contract
```

```text
update transformation logic
```

```text
migrate database schema
```

```text
coordinate downstream changes
```

The correct action depends on which components still expect the previous schema.

---

## Decision Guide

| Evidence                                                          | Likely Interpretation           | Next Investigation                             |
| ----------------------------------------------------------------- | ------------------------------- | ---------------------------------------------- |
| source differs from contract, no intended change identified       | upstream regression             | inspect producer change                        |
| source differs from contract, intended schema evolution confirmed | contract may be outdated        | inspect downstream compatibility               |
| source and contract agree, database differs                       | database schema may be outdated | inspect migration state                        |
| source and database agree, pipeline transformation fails          | downstream code may be outdated | inspect transformation assumptions             |
| multiple components use different schema versions                 | incomplete migration            | identify migration boundary                    |
| only a subset of records has incompatible values                  | possible data-quality issue     | inspect affected records and source generation |

This table provides investigation priorities, not guaranteed root causes.

---

## Recommended Actions

### Fix the Upstream Producer

Use when the incoming change was unintended.

Possible actions include:

* restore the required field
* restore expected datatype
* correct serialization
* correct field naming
* stop emitting malformed schema variants

After correction:

* regenerate or resend affected data when appropriate
* rerun validation
* confirm downstream compatibility

---

### Update the Data Contract

Use only when the intended schema has genuinely changed.

Before updating:

1. confirm the new schema is intentional
2. confirm downstream systems can support it
3. identify required database or code changes
4. update validation rules consistently

Do not weaken validation solely to make the current run pass.

---

### Migrate the Database

Use when the intended pipeline schema has changed but the target database remains on an older schema.

Possible actions include:

* add or rename columns
* change compatible column types
* modify nullability where appropriate
* update constraints

Database migrations should preserve data correctness and compatibility.

---

### Update Downstream Pipeline Logic

Use when transformation or loading code still assumes the old schema.

Possible actions include:

* update field mappings
* update parsers
* update type conversions
* update transformation logic
* update database insert logic

Verify the change against representative data before considering the incident resolved.

---

### Roll Back an Incomplete Schema Change

Use when an intentional migration was partially deployed and continuing would create inconsistent behavior.

Possible response:

* restore the previous compatible producer version
* restore previous contract expectations
* complete the coordinated migration later

The correct rollback strategy depends on current deployment state and should not be hard-coded in the Knowledge Base.

---

## Schema Drift vs Data Quality Failure

Schema drift and data-quality failures overlap but are not identical.

### Schema Drift

Primarily concerns changes in structure or representation.

Examples:

```text
column removed
```

```text
integer changed to string
```

```text
field renamed
```

```text
timestamp representation changed
```

### Data Quality Failure

Primarily concerns invalid or unexpected values within an otherwise expected schema.

Examples:

```text
null rate spike
```

```text
duplicate identifier
```

```text
out-of-range value
```

```text
malformed record
```

Some incidents may involve both.

For example:

```text
a previously non-null field becomes optional
```

could represent:

* intentional schema evolution, or
* a data-quality regression causing unexpected nulls

Use runtime evidence and the current contract to distinguish them.

---

## Evidence-Based Diagnosis

A schema mismatch describes a conflict between expectations.

It does not automatically identify which side is incorrect.

For example:

```text
Expected:
identifier = integer

Observed:
identifier = string
```

supports:

```text
The observed input does not match the currently declared datatype.
```

It does not by itself prove:

```text
The upstream producer is broken.
```

because the contract may be outdated.

Likewise:

```text
database insert rejected a string for an integer column
```

does not automatically prove that the input should be converted to an integer.

The intended schema must first be established.

When evidence is incomplete, state the mismatch and identify the next information required to determine which component should change.

---

## Important Cautions

### Do Not Automatically Modify Validation

A failing validation rule may be correctly detecting an incompatible change.

Do not respond to:

```text
expected integer but received string
```

by automatically changing the expected type to `string`.

First determine whether the string representation is intentional.

Validation exists to detect contract violations.

Changing validation merely to make the pipeline succeed can convert a visible failure into silent downstream corruption.

---

### New Data Is Not Automatically Wrong

A schema mismatch does not necessarily mean the producer is incorrect.

The source may have intentionally evolved.

Always distinguish:

```text
unexpected producer regression
```

from:

```text
intentional schema evolution
```

before selecting remediation.

---

### Do Not Hard-Code Dataset Schemas

This runbook should not define:

* dataset-specific required columns
* dataset-specific types
* business-specific identifiers
* target table names
* dataset-specific nullability rules

Those belong in dataset contracts or configuration.

The Knowledge Base should explain how to reason about schema mismatches.

---

### Do Not Assume the Database Is the Source of Truth

The database schema is one participant in the contract between systems.

It may itself be outdated.

Do not automatically coerce incoming data into the current database representation without determining the intended schema.

---

## Summary

When investigating schema drift:

```text
start from the actual failure
        ↓
inspect the current input schema
        ↓
retrieve the declared contract
        ↓
compare actual and expected schema
        ↓
inspect downstream schema when relevant
        ↓
identify exactly where schemas diverged
        ↓
determine whether the change was intentional
        ↓
fix the component that is inconsistent with the intended schema
```

The central principle is:

> A schema mismatch tells you that two system expectations disagree. It does not, by itself, tell you which expectation is wrong.
