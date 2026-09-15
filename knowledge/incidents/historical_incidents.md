# Historical Incidents

## Purpose

This document records historical incident patterns that may help diagnose future pipeline failures.

Historical incidents are useful for:

* recognizing recurring failure patterns
* generating root-cause hypotheses
* identifying useful investigation steps
* recalling previously successful remediation approaches

Historical incidents are not current runtime state.

A past incident may contain concrete details from the environment in which it occurred, but those details must not be assumed to apply to the current deployment.

The core rule is:

> Historical incidents are examples and precedent. Current environment configuration and runtime state must always be retrieved separately.

---

# Incident 1 — Identifier Datatype Change

## Symptoms

A pipeline validation task failed because an identifier field no longer matched its declared datatype.

Historical pattern:

```text
Expected representation:
integer-like identifier

Observed representation:
prefixed string identifier
```

Example conceptual change:

```text
12345
```

became:

```text
ID-12345
```

The validation layer reported a datatype or contract mismatch.

---

## Root Cause

The upstream producer changed the identifier representation.

The downstream data contract and pipeline expectations still described the previous integer representation.

The incident represented schema drift between:

```text
upstream producer
        ↓
declared contract
        ↓
downstream pipeline
```

The important distinction was whether the upstream change was accidental or intentional.

---

## Evidence

Relevant evidence included:

* the failing validation task reported a datatype mismatch
* current input values consistently used the new prefixed string representation
* the declared contract still expected an integer representation
* downstream components had not yet been updated for the new representation

The consistency of the new representation across the dataset suggested a producer-level change rather than a small number of malformed records.

---

## Resolution

Two possible resolution paths were identified.

### If the change was unintended

Restore the upstream producer to the expected identifier representation.

Then:

* regenerate affected data when appropriate
* rerun validation
* confirm downstream compatibility

### If the change was intentional

Treat the incident as coordinated schema evolution.

Required changes may include:

* update the dataset contract
* update transformation logic
* update downstream storage schema when necessary
* update downstream consumers
* validate the migration end to end

---

## Lessons

A datatype mismatch does not automatically prove that incoming data is wrong.

A systematic representation change may indicate schema evolution.

The reusable investigation pattern is:

```text
observe datatype mismatch
        ↓
inspect actual values
        ↓
compare against current contract
        ↓
determine whether change is isolated or systematic
        ↓
determine whether change was intentional
```

Do not change validation rules solely to make the pipeline pass.

---

# Incident 2 — Invalid Timestamp

## Symptoms

A validation task failed because a timestamp field contained a value that could not be parsed as a datetime.

Historical pattern:

```text
expected:
valid datetime value

observed:
non-datetime string
```

The pipeline reported an invalid timestamp or parsing failure.

---

## Root Cause

The upstream source produced an invalid timestamp representation.

The failure was traced to a serialization or formatting problem before the data reached the validation stage.

The invalid value did not represent an intended timestamp format change.

It was malformed input.

---

## Evidence

Relevant evidence included:

* the validation task failed on timestamp parsing
* most records contained valid timestamp values
* a subset of records contained non-datetime strings
* the invalid values were already present in the source input
* the declared contract still matched the intended timestamp format

The fact that valid and invalid representations were mixed within the same dataset suggested malformed records rather than coordinated schema evolution.

---

## Resolution

The upstream timestamp generation or serialization logic was corrected.

Depending on the available authoritative data, affected records could then be:

* regenerated
* repaired
* reprocessed

The pipeline was rerun after valid timestamp values were restored.

---

## Lessons

An invalid timestamp can represent several different failure patterns.

For example:

```text
small number of arbitrary invalid strings
```

may indicate malformed records.

In contrast:

```text
all timestamps changed consistently to a new format
```

may indicate intentional schema or format evolution.

The distribution of invalid values is therefore important evidence.

Do not automatically modify timestamp parsing rules until the intended format is known.

---

# Incident 3 — Null-Rate Spike

## Symptoms

A field that was normally populated suddenly contained a much larger proportion of null values.

The validation task reported:

```text
null rate exceeds configured threshold
```

The field still existed and its general schema had not changed.

The problem was a change in data completeness.

---

## Root Cause

The upstream data source experienced a data-quality regression that caused the field to stop being populated for a significant portion of records.

The issue was not caused by an intentionally relaxed nullability requirement.

The existing contract still represented the intended data-quality expectation.

---

## Evidence

Relevant evidence included:

* the current null rate exceeded the configured threshold
* the affected field existed in the input
* a large portion of records contained null values
* previous or expected behavior indicated the field should normally be populated
* the contract still required a lower null rate
* the issue appeared in the current input rather than being introduced by downstream loading

The size of the increase indicated a systematic problem rather than a few isolated incomplete records.

---

## Resolution

The upstream source responsible for populating the field was investigated and corrected.

Affected data was regenerated or reprocessed when possible.

The configured null threshold was **not** automatically increased.

The threshold would only be changed if the intended business or data-quality requirement had genuinely changed.

---

## Lessons

A threshold violation is a symptom.

It does not automatically identify the upstream component responsible.

Useful investigation questions include:

* How many rows are affected?
* Which columns are affected?
* Did related fields become null at the same time?
* Is the issue isolated or widespread?
* Did an upstream enrichment or extraction process fail?

A sudden null-rate increase should generally trigger investigation before threshold modification.

Do not relax a threshold merely because current data violates it.

---

# Incident 4 — Duplicate Identifier

## Symptoms

A validation task detected repeated values in a field declared to be unique.

Historical symptom:

```text
duplicate identifier detected
```

Multiple records shared the same identifier.

---

## Root Cause

The incident was consistent with repeated upstream generation or processing.

Possible contributing mechanisms included:

* upstream retries
* duplicate event generation
* overlapping ingestion
* failed deduplication
* non-idempotent processing

The important investigation question was whether repeated identifiers genuinely represented invalid duplicates.

---

## Evidence

Relevant evidence included:

* uniqueness validation failed
* repeated identifier values were present in the current dataset
* multiple records were associated with the same identifier
* the current contract declared the field unique

Further inspection was needed to determine whether the duplicated records were:

```text
identical repeated records
```

or:

```text
different records sharing the same identifier
```

That distinction affected the final remediation.

---

## Resolution

The pipeline did not automatically delete repeated records.

First, the uniqueness requirement was confirmed against intended business semantics.

When the records were confirmed to be invalid duplicates, remediation could include:

* correcting upstream retry behavior
* restoring idempotent generation
* correcting repeated ingestion
* repairing deduplication logic
* removing invalid duplicate records according to business rules

If repeated identifiers were found to be legitimate, the contract itself required review instead.

---

## Lessons

A duplicate identifier is evidence of a uniqueness-contract violation.

It does not automatically prove that records should be removed.

Before deduplicating, determine:

* what defines a logical record
* whether repeated identifiers are allowed
* whether duplicate records are identical
* whether retries or reprocessing occurred
* whether the uniqueness rule is still valid

Deduplication without business context may destroy legitimate data.

---

# Incident 5 — Database Connection Addressing Problem

## Symptoms

A pipeline task failed while attempting to connect to PostgreSQL.

The runtime error included:

```text
connection refused
```

The database service itself was available.

---

## Root Cause

The application was running inside a container but attempted to connect using a database address intended for host-side access.

The address was valid from one network context but not from the application's current container network context.

The incident was therefore caused by host-versus-container addressing confusion.

Conceptually:

```text
address valid from host
        ≠
address valid from container network
```

---

## Evidence

Relevant evidence included:

* the task log reported a connection failure
* the database service was running
* the application executed inside a container
* the configured database address corresponded to host-side access
* the failing container could not reach PostgreSQL through that address
* the deployment provided a different address appropriate for container-to-container communication

The failure occurred before successful authentication.

Therefore, incorrect credentials were not the primary explanation.

---

## Resolution

The application connection configuration was updated to use the database address appropriate for that deployment's container network.

The exact address came from that deployment's environment configuration.

The pipeline was then able to establish the expected connection.

---

## Lessons

Applications running on the host and applications running inside containers may require different connection addresses.

A reusable networking principle is:

```text
host-to-container communication
may use host-accessible published ports
```

while:

```text
container-to-container communication
may use service-visible names and internal ports
```

These are general patterns, not fixed configuration values.

When a connection failure occurs:

```text
determine where the client is running
        ↓
retrieve current environment configuration
        ↓
determine where the database is running
        ↓
verify the address from the client's network context
```

Do not copy the hostname or port from this historical incident into a current diagnosis.

---

# Cross-Incident Patterns

Historical incidents are most useful when they reveal recurring diagnostic patterns.

---

## Pattern — Contract Violation Does Not Identify Which Side Is Wrong

Several incidents involved a mismatch between observed data and declared expectations.

Examples include:

```text
datatype mismatch
```

```text
null threshold violation
```

```text
uniqueness violation
```

A contract violation proves:

```text
observed behavior
≠
declared expectation
```

It does not automatically prove:

```text
observed behavior is incorrect
```

The contract itself may be outdated after an intentional system change.

The Agent should determine the intended behavior before changing either data or validation rules.

---

## Pattern — Isolated vs Systematic Failure

The distribution of invalid values is useful evidence.

For example:

```text
one malformed timestamp
```

suggests a different failure pattern from:

```text
every timestamp uses a new representation
```

Similarly:

```text
three duplicate records
```

may suggest retry behavior, while:

```text
most identifiers repeat
```

may indicate a broader generation or ingestion problem.

Useful questions include:

* How many rows are affected?
* What percentage of the dataset is affected?
* Are invalid values consistent?
* Did the entire representation change?
* Are only specific records affected?

---

## Pattern — Failure Symptoms Are Not Root Causes

Examples:

```text
connection refused
```

is a symptom.

Possible causes include:

* unavailable service
* incorrect host
* incorrect port
* network problem
* network-context mismatch

Similarly:

```text
null rate exceeds threshold
```

is a symptom.

Possible causes include:

* upstream regression
* failed enrichment
* partial extraction
* transformation error
* outdated expectation

Historical precedent should help generate hypotheses, not skip investigation.

---

## Pattern — Investigate the Earliest Direct Failure

When a pipeline has dependency propagation such as:

```text
validate = failed
transform = upstream_failed
load = upstream_failed
```

the primary historical investigation pattern is:

```text
inspect validate first
```

The downstream states usually represent consequences rather than independent failures.

Historical incidents should therefore be matched against the original failing task, not only against downstream symptoms.

---

## Pattern — Do Not Repair Data Before Understanding Semantics

Several historical incident types can tempt automatic remediation.

Examples include:

```text
duplicate identifier
→ delete duplicates
```

```text
null spike
→ relax threshold
```

```text
datatype change
→ cast values
```

```text
invalid timestamp
→ silently skip record
```

These actions may make the pipeline succeed while hiding the true problem.

The preferred pattern is:

```text
detect violation
        ↓
inspect evidence
        ↓
determine intended behavior
        ↓
identify responsible component
        ↓
apply targeted remediation
```

---

# Using Historical Incidents During Diagnosis

Historical incidents should be treated as precedent.

A useful reasoning flow is:

```text
current runtime evidence
        ↓
retrieve similar historical incident
        ↓
extract possible failure pattern
        ↓
inspect current evidence for that pattern
        ↓
confirm or reject hypothesis
```

Avoid:

```text
historical incident looks similar
        ↓
assume identical root cause
```

Similarity is not proof.

---

## Good Use of Historical Knowledge

Current evidence:

```text
database connection refused
```

Historical incident:

```text
a container previously used a host-side database address
```

Good reasoning:

```text
host/container network addressing is a possible category
```

Then inspect:

* current execution environment
* current configured hostname
* current configured port
* current database availability
* current network reachability

---

## Bad Use of Historical Knowledge

Current evidence:

```text
database connection refused
```

Historical incident:

```text
past deployment used a different container address
```

Bad reasoning:

```text
replace current hostname with the historical hostname
```

The historical value may not exist in the current deployment.

---

## Good Use of Historical Data-Quality Knowledge

Current evidence:

```text
duplicate identifier detected
```

Historical incident:

```text
previous duplicate incident was caused by retry behavior
```

Good reasoning:

```text
investigate retries or repeated ingestion as one hypothesis
```

Then inspect the current records and execution history.

---

## Bad Use of Historical Data-Quality Knowledge

Current evidence:

```text
duplicate identifier detected
```

Historical incident:

```text
previous incident was caused by retry behavior
```

Bad reasoning:

```text
current incident must also be caused by retries
```

Other causes remain possible until supported by current evidence.

---

# Historical Knowledge vs Current Configuration

Historical incident records may contain facts that were true at the time of the incident.

Examples include:

* where an application was running
* which network context it used
* what representation an upstream producer emitted
* which component introduced invalid data

These facts are useful as evidence about the historical incident.

They must not be treated as current configuration.

Always maintain:

```text
historical configuration
        =
fact about previous incident
```

and:

```text
current configuration
        =
must be retrieved from current environment
```

Historical records should teach failure patterns, not act as a configuration store.

---

# Historical Knowledge vs Runtime Evidence

Historical incidents answer:

```text
What happened before?
```

Runtime tools answer:

```text
What is happening now?
```

A diagnosis should prioritize current runtime evidence.

Historical knowledge may help determine:

* what to inspect next
* which failure categories are plausible
* which previously observed patterns resemble the current incident

It should not replace:

* current Airflow logs
* current task states
* current dataset inspection
* current contract
* current database schema
* current SQL results
* current environment configuration

---

# Retrieval Guidance

Each incident in this document is intended to be independently useful when retrieved.

Useful semantic matches include:

### Identifier Datatype Change

Relevant to queries involving:

* datatype mismatch
* schema drift
* identifier format change
* integer-to-string change
* upstream schema evolution

### Invalid Timestamp

Relevant to queries involving:

* invalid datetime
* timestamp parsing
* malformed date
* serialization problem
* mixed timestamp formats

### Null-Rate Spike

Relevant to queries involving:

* missing data
* unexpected nulls
* null threshold
* completeness regression
* failed enrichment

### Duplicate Identifier

Relevant to queries involving:

* duplicate records
* uniqueness violation
* repeated ingestion
* retry behavior
* deduplication failure

### Database Connection Addressing Problem

Relevant to queries involving:

* connection refused
* PostgreSQL connectivity
* Docker networking
* host vs container address
* container-to-container communication

Retrieved incidents should be used as investigation context, not as direct proof of the current root cause.

---

# Core Principles

Historical incident knowledge should preserve the following rules:

```text
past similarity
≠
current proof
```

```text
historical configuration
≠
current configuration
```

```text
historical resolution
≠
automatic current remediation
```

```text
historical pattern
→
current hypothesis
→
runtime verification
```

The central principle is:

> Historical incidents provide precedent for how failures can occur. The current root cause must still be established using current runtime evidence and current configuration.
