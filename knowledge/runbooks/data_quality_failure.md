# Data Quality Failure Runbook

## Purpose

Use this runbook when a pipeline fails because observed data violates an expected quality rule or business constraint.

Common data-quality failures include:

* null-rate spikes
* duplicate identifiers
* invalid formats
* datatype violations
* out-of-range values
* malformed records
* unexpected missing values
* invalid categorical values
* inconsistent records

This runbook provides general troubleshooting guidance.

Dataset-specific thresholds, required fields, uniqueness rules, accepted ranges, and business constraints must come from the current dataset contract or configuration.

Do not hard-code those values in the Knowledge Base.

---

## What a Data Quality Failure Means

A data-quality failure occurs when actual data does not satisfy an expected quality constraint.

A simplified pattern is:

```text
observed data
        ↓
quality check
        ↓
declared expectation
        ↓
violation detected
```

Examples include:

```text
observed null rate > configured null threshold
```

```text
duplicate values detected in a field expected to be unique
```

```text
timestamp cannot be parsed
```

```text
numeric value falls outside an allowed range
```

A validation failure identifies a mismatch between observed data and an expectation.

It does not automatically identify the upstream root cause.

---

## Common Symptoms

### Null-Rate Spike

Typical errors include:

```text
null rate exceeds configured threshold
```

or:

```text
too many missing values
```

Possible causes include:

* upstream producer stopped populating a field
* source extraction failed partially
* upstream transformation introduced nulls
* data mapping failed
* new source records legitimately omit the field
* contract expectations are outdated

A null spike may affect:

* one column
* several related columns
* a subset of rows
* most or all records

The scale and distribution of the nulls are important evidence.

---

### Duplicate Identifier

Typical errors include:

```text
duplicate identifier detected
```

or:

```text
uniqueness constraint violated
```

Possible causes include:

* upstream retry produced duplicate records
* source emitted the same event more than once
* deduplication step failed
* batch overlap caused repeated ingestion
* identifier generation is incorrect
* records that appear duplicated are actually valid business events
* uniqueness assumption is incorrect

Do not immediately delete duplicate records.

First determine whether uniqueness is genuinely required.

---

### Invalid Format

Typical errors include:

```text
invalid datetime
```

```text
invalid date format
```

```text
could not parse value
```

```text
malformed value
```

Possible causes include:

* incorrect serialization
* inconsistent producer formatting
* malformed source records
* locale or format changes
* source field contains a non-data placeholder
* upstream schema or representation changed

Inspect representative invalid values before deciding whether the parser or the producer should change.

---

### Datatype Violation

Typical errors include:

```text
expected numeric value but received string
```

```text
invalid input syntax for integer
```

```text
cannot convert value to expected type
```

Possible causes include:

* malformed records
* producer representation changed
* mixed types within a field
* unexpected sentinel values
* parsing logic is incorrect
* data contract is outdated

Datatype failures may overlap with schema drift.

If the representation changed systematically across the dataset, investigate schema evolution as well as data quality.

---

### Out-of-Range Value

Typical errors include:

```text
value violates numeric range
```

```text
value exceeds configured maximum
```

```text
value below expected minimum
```

Possible causes include:

* upstream computation error
* incorrect units
* bad source measurement
* parsing issue
* corrupted data
* legitimate new business behavior
* threshold no longer matches requirements

Do not change the allowed range merely because new data violates it.

First determine whether the values are incorrect or the expectation has genuinely changed.

---

### Malformed Record

Symptoms may include:

```text
record cannot be parsed
```

```text
incorrect number of fields
```

```text
invalid serialized record
```

Possible causes include:

* truncated source record
* incorrect delimiter
* escaping or quoting problem
* incomplete upstream write
* mixed file formats
* corrupted input

Malformed records should be investigated at the source and record level before attempting to silently skip them.

---

## Common Root-Cause Categories

### Upstream Data Generation Regression

The source producer generated values that no longer satisfy the expected quality contract.

Examples include:

* required fields becoming null
* invalid timestamps
* incorrect identifiers
* invalid numeric values
* malformed rows

Evidence may include:

* failures begin with a new batch or producer deployment
* previous data satisfied the same contract
* invalid values are present directly in source input
* downstream code has not changed

Recommended response:

* identify the producer responsible for the invalid values
* correct upstream generation
* regenerate affected data when appropriate
* rerun validation after correction

---

### Partial Upstream Failure

An upstream system may continue producing records while failing to populate some fields correctly.

Typical patterns include:

```text
most fields remain normal
one or several fields suddenly become null
```

or:

```text
only one subset of records contains malformed values
```

Possible causes include:

* partial service outage
* failed enrichment
* failed join or lookup
* unavailable upstream dependency
* incomplete extraction

Recommended response:

* identify which records and columns are affected
* inspect the common upstream dependency
* determine whether the failure is localized or systematic

---

### Duplicate Generation or Retry

Repeated upstream processing may produce multiple copies of the same logical record.

Possible causes include:

* producer retry without idempotency
* batch overlap
* repeated ingestion
* failed checkpointing
* duplicate source events

Evidence should distinguish:

```text
identical duplicated records
```

from:

```text
different legitimate records sharing the same identifier
```

Recommended response:

* identify where duplication entered the pipeline
* fix retry or ingestion behavior
* deduplicate only when business semantics confirm that duplicated records are invalid

---

### Incorrect Transformation Logic

The source may be valid while pipeline transformation creates invalid values.

Examples include:

* transformation converts valid values to null
* parsing logic rejects valid input
* calculation generates impossible values
* join logic duplicates rows
* type conversion corrupts values

Evidence may include:

```text
source input is valid
```

but:

```text
transformed output violates the contract
```

Recommended response:

* compare data before and after transformation
* isolate the transformation introducing the violation
* correct transformation logic

---

### Contract or Threshold Is Outdated

The data may reflect legitimate new behavior while the current contract still describes an older expectation.

Examples include:

* a field is now legitimately optional
* a valid business range expanded
* duplicate values are now allowed by business semantics
* a new format was intentionally introduced

Before changing the contract:

1. confirm the behavior is intentional
2. confirm the new expectation
3. determine downstream impact
4. update contract and dependent systems consistently

Do not weaken quality rules solely because they are currently failing.

---

### Incorrect Source or Dataset

A pipeline may process the wrong input.

Symptoms may include:

* unusually high failure rate
* many fields violating expectations simultaneously
* unexpected value distributions
* schema and quality assumptions both failing

Recommended response:

* verify the current input source
* verify the intended dataset
* inspect file or batch identity
* correct upstream routing or selection when necessary

---

## Investigation Workflow

Use the following sequence:

```text
identify the actual failed task
        ↓
inspect the exact error
        ↓
inspect the affected dataset
        ↓
retrieve the declared contract
        ↓
measure affected rows and columns
        ↓
inspect representative invalid records
        ↓
determine whether the issue is isolated or systemic
        ↓
compare upstream and downstream stages when relevant
        ↓
identify the likely source of the bad data
        ↓
select remediation supported by evidence
```

---

## Step 1 — Identify the Actual Failed Task

Start with the task that directly failed.

For example:

```text
validate_data = failed
transform_data = upstream_failed
load_data = upstream_failed
```

The primary investigation should begin with `validate_data`.

Downstream tasks may simply reflect dependency failure.

Do not treat every downstream task state as an independent data-quality incident.

---

## Step 2 — Inspect the Exact Error

Extract the specific validation failure.

Examples:

```text
null rate exceeds configured threshold
```

```text
duplicate identifier detected
```

```text
invalid datetime
```

```text
value outside expected range
```

Avoid reducing specific evidence to vague descriptions such as:

```text
bad data
```

The exact violated rule guides the next investigation step.

---

## Step 3 — Inspect the Current Dataset

Inspect the actual data associated with the failed run.

Relevant observations may include:

* row count
* column names
* null counts
* null rates
* uniqueness statistics
* observed datatypes
* representative values
* min/max values
* malformed records

These observations are runtime evidence.

They should come from current inspection tools, not from the Knowledge Base.

---

## Step 4 — Retrieve the Declared Contract

Retrieve the current dataset-specific expectations.

Relevant contract information may include:

* required fields
* expected types
* null thresholds
* uniqueness requirements
* accepted formats
* numeric ranges

The contract defines what the pipeline currently expects.

Do not assume that a generic runbook knows the dataset-specific threshold or business rule.

---

## Step 5 — Quantify the Failure

Determine how much data is affected.

Useful questions include:

* How many rows violate the rule?
* What percentage of the dataset is affected?
* Which columns are affected?
* Are all records affected?
* Is the failure concentrated in one subset?
* Did the issue begin at a particular point in the batch?

For example:

```text
3 invalid rows out of 1,000,000
```

and:

```text
900,000 invalid rows out of 1,000,000
```

may indicate very different failure patterns.

---

## Step 6 — Inspect Representative Invalid Records

Inspect examples of affected values.

For a timestamp failure, compare values such as:

```text
valid:
2026-09-15T10:15:00
```

and:

```text
invalid:
not-a-date
```

For duplicate identifiers, inspect the duplicated records.

Determine whether they are:

```text
identical duplicates
```

or:

```text
different records sharing the same identifier
```

For null failures, inspect whether affected records share a common pattern.

Representative values help distinguish parser problems, producer problems, and legitimate edge cases.

---

## Step 7 — Determine Whether the Issue Is Isolated or Systemic

### Isolated Failure

Examples:

* a few malformed records
* one corrupt line
* a small subset of invalid timestamps
* duplicate records from one retry

Possible direction:

* repair or quarantine affected records
* investigate the localized upstream event

### Systemic Failure

Examples:

* most values in a column are suddenly null
* all identifiers use a new representation
* every timestamp uses a different format
* duplicate rate increased across the full batch

Possible direction:

* investigate upstream deployment or source-wide change
* investigate contract or schema evolution
* investigate pipeline transformation logic

Scale is important evidence for root-cause reasoning.

---

## Step 8 — Identify Where the Problem Entered the Pipeline

When possible, compare stages.

```text
source input
        ↓
extraction
        ↓
validation
        ↓
transformation
        ↓
load
```

If invalid data already exists in the source:

```text
likely upstream/source problem
```

If source data is valid but transformed output becomes invalid:

```text
likely pipeline transformation problem
```

If data and contract agree but database constraints reject the values:

```text
investigate downstream schema or database expectations
```

Do not attribute every data-quality failure to the upstream producer without evidence.

---

## Questions to Investigate

### Scope

* How many rows are affected?
* What percentage of the dataset is affected?
* Which columns are affected?
* Is the issue isolated or widespread?
* Are affected rows clustered around a particular source or time?

### Contract

* Which exact contract rule failed?
* Is the current contract still correct?
* Is the violated rule a technical constraint or a business requirement?
* Has the intended behavior changed?

### Upstream

* Did the upstream producer recently change?
* Did source formatting change?
* Did an upstream dependency fail?
* Did retries or reprocessing occur?
* Was the current input generated differently from previous successful inputs?

### Duplicates

* Are duplicate records identical?
* Do they share only an identifier?
* Could the repeated identifier represent legitimate business behavior?
* Is uniqueness genuinely required for this field?

### Nulls

* Which fields experienced the null increase?
* Did related fields become null together?
* Is the spike concentrated in one subset?
* Did an upstream enrichment or lookup fail?

### Formats and Types

* Are invalid values consistently using a new representation?
* Are only a few records malformed?
* Could the producer have intentionally changed serialization?
* Is parsing logic consistent with the declared contract?

---

## Symptom-to-Investigation Guide

| Symptom              | Investigate First                                    | Possible Root Causes                                        |
| -------------------- | ---------------------------------------------------- | ----------------------------------------------------------- |
| null-rate spike      | affected rows, affected columns, upstream population | producer regression, failed enrichment, incomplete source   |
| duplicate identifier | duplicate records and business semantics             | retries, repeated ingestion, deduplication failure          |
| invalid datetime     | representative invalid values                        | serialization error, malformed records, format change       |
| datatype violation   | observed values and current contract                 | malformed data, schema evolution, mixed types               |
| out-of-range value   | value distribution and business expectation          | upstream calculation error, wrong units, outdated threshold |
| malformed record     | raw source representation                            | corruption, truncation, delimiter or serialization problem  |

This table identifies investigation priorities, not guaranteed root causes.

---

## Recommended Actions

### Fix Upstream Generation

Use when runtime evidence shows the source producer generated invalid data.

Possible actions include:

* restore required field population
* correct timestamp serialization
* correct identifier generation
* correct invalid numeric values
* correct malformed record construction

After correction, regenerate or resend affected data when appropriate.

---

### Repair Malformed Records

Use when invalid records can safely be corrected and the correct representation is known.

Examples may include:

* repairing serialization errors
* correcting known formatting mistakes
* reprocessing records from the authoritative source

Avoid inventing values when the correct data is unknown.

---

### Quarantine Invalid Records

Use when:

* a small subset of records is invalid
* valid records can safely continue
* business and system requirements allow partial processing

Quarantined records should remain visible for investigation and remediation.

Quarantine should not become a mechanism for silently discarding unexpected data.

---

### Deduplicate Records

Use only when business semantics confirm that duplicates are invalid.

Before deduplicating, determine:

* what defines record identity
* which duplicate should be retained
* whether duplicated values represent retries or legitimate repeated events
* whether downstream systems rely on all records

Do not automatically remove records solely because one field repeats.

---

### Correct Transformation Logic

Use when source data satisfies the intended contract but pipeline processing introduces invalid values.

Possible actions include:

* fix parsing
* fix type conversion
* correct joins
* correct calculations
* restore idempotent transformation behavior

Validate output after the transformation change.

---

### Update the Contract

Use only when intended requirements have genuinely changed.

Possible updates include:

* revised null threshold
* revised accepted format
* revised uniqueness rule
* revised datatype
* revised numeric range

Before updating:

```text
confirm intended requirement
        ↓
evaluate downstream impact
        ↓
update contract
        ↓
update dependent components if necessary
        ↓
validate new behavior
```

A failing pipeline alone is not sufficient reason to relax the contract.

---

## Special Case — Null-Rate Spike

A null-rate spike should be investigated as a distribution change, not merely as individual missing values.

Useful evidence includes:

```text
previous or expected behavior
```

compared with:

```text
current observed null rate
```

Investigate:

* number of null rows
* percentage of affected rows
* which columns changed
* whether related fields changed together
* whether a particular source subset is affected

Possible interpretations include:

```text
upstream regression
```

```text
failed enrichment
```

```text
partial extraction
```

```text
intentional change in field availability
```

Do not automatically raise the allowed null threshold.

A threshold should change only when the intended data-quality expectation changes.

---

## Special Case — Duplicate Identifier

A duplicate identifier indicates that the observed data conflicts with a uniqueness expectation.

It does not automatically mean duplicate rows should be deleted.

Investigate:

```text
Which identifier values repeat?
```

```text
How many records are affected?
```

```text
Are the records otherwise identical?
```

```text
Did retries or repeated ingestion occur?
```

```text
Is uniqueness actually a business requirement?
```

Possible root causes include:

* upstream retry
* duplicate event generation
* overlapping batches
* failed deduplication
* non-idempotent processing
* incorrect uniqueness assumption

Only deduplicate after determining the intended record semantics.

---

## Special Case — Invalid Timestamp

An invalid timestamp may indicate:

* malformed input
* upstream formatting problem
* mixed timestamp formats
* source serialization bug
* intentional format change
* parser that no longer matches the intended format

Inspect the exact invalid values.

For example:

```text
mostly valid timestamps
+
one arbitrary string
```

suggests a different failure pattern from:

```text
every timestamp changed to a new consistent format
```

The first may indicate malformed records.

The second may indicate schema or format evolution.

---

## Special Case — Out-of-Range Values

An out-of-range failure requires distinguishing incorrect values from outdated expectations.

Investigate:

* observed minimum and maximum
* distribution of values
* number of violations
* unit or scale changes
* source computation
* current business expectation

For example, a sudden order-of-magnitude increase may indicate:

```text
unit conversion error
```

while a small consistent expansion may indicate:

```text
legitimate change in expected range
```

Do not automatically clamp values or widen thresholds without understanding the cause.

---

## Data Quality Failure vs Schema Drift

These categories overlap but should remain conceptually distinct.

### Data Quality Failure

The structure may remain correct while individual values violate expectations.

Examples:

```text
null spike
```

```text
duplicate identifier
```

```text
invalid value
```

```text
out-of-range measurement
```

### Schema Drift

The structure or representation itself changes.

Examples:

```text
column removed
```

```text
column renamed
```

```text
integer representation changed to string
```

```text
timestamp representation changed globally
```

A systematic datatype or format change may initially appear as a data-quality failure but actually represent schema evolution.

Use observed scope and consistency to distinguish them.

---

## Evidence-Based Diagnosis

A validation failure is evidence of a violated expectation, not necessarily evidence of its cause.

For example:

```text
Evidence:
null rate exceeded the configured threshold
```

supports:

```text
The current dataset contains more null values than the declared contract permits.
```

It does not automatically prove:

```text
The upstream producer is broken.
```

Possible alternatives include:

* failed transformation
* partial enrichment failure
* changed upstream semantics
* outdated contract

Likewise:

```text
duplicate identifier detected
```

does not automatically prove:

```text
the duplicated rows should be deleted
```

because uniqueness may need to be re-evaluated against business semantics.

State only the strongest conclusion supported by runtime evidence.

When evidence is incomplete, recommend the next investigation step.

---

## Important Cautions

### Do Not Silently Ignore Validation Failures

Do not disable or bypass a quality rule merely to make the pipeline succeed.

A validation failure may be preventing incorrect or corrupted data from reaching downstream systems.

Investigate the mismatch first.

---

### Do Not Automatically Relax Thresholds

A spike in nulls or out-of-range values is not, by itself, evidence that the threshold is too strict.

Determine whether:

```text
the data became incorrect
```

or:

```text
the intended expectation genuinely changed
```

before updating thresholds.

---

### Do Not Automatically Delete Duplicates

Repeated identifiers require business interpretation.

Deleting rows without understanding record identity may remove legitimate events.

---

### Do Not Assume Every Failure Is Upstream

Invalid data may be introduced by:

* extraction
* transformation
* parsing
* joins
* downstream processing

Compare pipeline stages when evidence is available.

---

### Do Not Hard-Code Dataset-Specific Rules

This runbook should not define:

* specific column names
* specific null thresholds
* specific identifier fields
* specific numeric limits
* dataset-specific allowed formats
* dataset-specific uniqueness requirements

Those belong in the current dataset contract or configuration.

The Knowledge Base should explain how to interpret and investigate violations.

---

## Summary

When investigating a data-quality failure:

```text
identify the actual failed task
        ↓
inspect the exact validation error
        ↓
inspect the current dataset
        ↓
retrieve the declared contract
        ↓
quantify affected rows and columns
        ↓
inspect representative invalid records
        ↓
determine whether the issue is isolated or systemic
        ↓
identify where the invalid data entered the pipeline
        ↓
determine whether the contract is still correct
        ↓
apply remediation supported by evidence
```

The central principle is:

> A data-quality rule tells you what expectation was violated. Runtime evidence is required to determine why it was violated and which component should change.
