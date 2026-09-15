# PostgreSQL Connection Failure Runbook

## Purpose

Use this runbook when a pipeline task or application cannot establish or authenticate a connection to PostgreSQL.

Typical errors include:

* `connection refused`
* `connection timeout`
* `could not connect to server`
* hostname or DNS resolution failure
* authentication failure
* PostgreSQL client `OperationalError`
* server unavailable or unreachable

This runbook provides general troubleshooting knowledge. It does not define the hostname, port, credentials, or network configuration of the current deployment.

Always retrieve current environment configuration and runtime evidence before recommending a specific connection address or credential change.

---

## Common Symptoms

### Connection Refused

Typical messages include:

```text
connection refused
```

or:

```text
could not connect to server
```

A refusal usually means the client reached the target host but no service accepted the connection on the requested address and port.

Possible causes include:

* PostgreSQL is not running.
* PostgreSQL is still starting.
* The configured port is incorrect.
* The client is using the wrong network address.
* PostgreSQL is not listening on the expected interface.
* Container and host networking addresses have been confused.

A connection refusal does **not** by itself indicate an incorrect password.

---

### Connection Timeout

Typical symptoms include:

```text
connection timed out
```

or a connection attempt that waits for a long period before failing.

Possible causes include:

* the database host is unreachable
* network routing problems
* firewall or network policy restrictions
* incorrect hostname or IP address
* incorrect port
* unavailable database service
* connectivity problems between containers, hosts, or networks

Timeouts should be investigated primarily as connectivity or availability problems before authentication problems.

---

### Hostname Resolution Failure

Typical messages may indicate:

```text
name or service not known
```

```text
temporary failure in name resolution
```

```text
could not translate host name
```

Possible causes include:

* incorrect hostname
* unavailable DNS or container service discovery
* the application is running in a different network context than expected
* a hostname valid in one environment is being reused in another

Verify the hostname from the current environment configuration rather than assuming a previously used value is correct.

---

### Authentication Failure

Typical messages include:

```text
password authentication failed
```

```text
authentication failed
```

Authentication errors usually mean the client successfully reached PostgreSQL, but PostgreSQL rejected the supplied identity or authentication method.

Possible causes include:

* incorrect username
* incorrect password
* credentials are outdated
* authentication configuration does not permit the connection
* the requested database or user is incorrect
* the user does not have the required access

Authentication should normally be investigated only after evidence shows that the connection successfully reached the PostgreSQL server.

---

## Common Root-Cause Categories

### Database Service Unavailable

The PostgreSQL process or service may not be running.

Evidence may include:

* connection refused
* database container or service stopped
* health checks failing
* startup logs showing termination or failure

Recommended response:

1. Confirm whether the database service is running.
2. Inspect service or container health.
3. Inspect PostgreSQL startup logs when available.
4. Restore the database service before changing client configuration.

---

### Database Still Starting

A pipeline may attempt to connect before PostgreSQL has finished initialization.

Evidence may include:

* failures immediately after environment startup
* later connection attempts succeeding without configuration changes
* database health checks initially reporting unhealthy or starting

Recommended response:

* confirm database readiness
* use readiness or health checks where appropriate
* ensure dependent services do not assume PostgreSQL is immediately available

Do not classify a startup race as a credential problem without authentication evidence.

---

### Incorrect Hostname

The configured hostname may not identify the PostgreSQL service from the application's current execution environment.

Possible causes include:

* stale configuration
* hostname copied from another deployment
* host/container addressing confusion
* service discovery configuration changed

Recommended response:

1. Retrieve the current environment configuration.
2. Determine where the application is running.
3. Determine where PostgreSQL is running.
4. Verify that the configured hostname is valid from the application's network context.

Do not recommend a specific replacement hostname based only on historical examples.

---

### Incorrect Port

The application may target a port where PostgreSQL is not listening.

Possible causes include:

* confusion between a container port and a published host port
* environment configuration mismatch
* PostgreSQL listening on a different configured port
* stale deployment settings

Recommended response:

* retrieve the current configured database port
* verify the port exposed by the current deployment
* distinguish internal service ports from host-published ports
* test connectivity using the address appropriate to the application's execution environment

---

### Network Connectivity Problem

The application and PostgreSQL may be unable to communicate even when both are running.

Possible causes include:

* different container networks
* routing problems
* firewall restrictions
* network policy restrictions
* unreachable host
* incorrect service discovery

Recommended response:

1. Confirm both services are running.
2. Verify their network relationship.
3. Test whether the configured database host is reachable from the application environment.
4. Test whether the configured database port is reachable.
5. Investigate network configuration when reachability fails.

---

### Incorrect Credentials

The application may reach PostgreSQL successfully but authenticate with invalid credentials.

Evidence should normally include an explicit authentication error.

Recommended response:

* verify the configured username
* verify that the correct credential source is being used
* verify credentials against the current deployment configuration
* rotate or correct credentials when necessary

Do not expose passwords or secrets in debugging output, logs, or knowledge documents.

---

### Authentication or Authorization Configuration

Credentials may be valid while PostgreSQL authentication or access configuration rejects the connection.

Possible causes include:

* the user is not permitted to connect
* the database name is incorrect
* the requested user does not exist
* authentication rules reject the client's connection context
* required privileges are missing

Distinguish:

```text
cannot authenticate
```

from:

```text
authenticated but cannot perform an operation
```

The first is a connection or authentication problem. The second is normally an authorization or permission problem after connection establishment.

---

### Container Networking Confusion

Applications running on the host and applications running inside containers may require different database addresses.

A database address is meaningful only from a particular network context.

#### Container-to-Container Communication

When an application and PostgreSQL run in containers on the same managed network, communication commonly uses:

```text
service name + container port
```

The published host port may not be the correct address for container-to-container communication.

#### Host-to-Container Communication

When an application runs directly on the host and PostgreSQL runs inside a container, communication commonly uses:

```text
host-accessible address + published host port
```

The container's internal service name may not be resolvable from the host.

These are general networking patterns, not fixed deployment rules.

**Always retrieve the current environment configuration before recommending a specific hostname or port.**

---

## Investigation Workflow

Use the following sequence to avoid jumping prematurely to a root cause.

```text
inspect original error
        ↓
identify the failing task or application
        ↓
classify the error type
        ↓
check database service availability
        ↓
retrieve current connection configuration
        ↓
verify hostname and port for the current network context
        ↓
test network reachability
        ↓
if the server is reached, investigate authentication
        ↓
confirm root cause using runtime evidence
```

### Step 1 — Inspect the Original Error

Start with the exact failure from the task log or application log.

Determine whether the symptom is primarily:

* connection refused
* connection timeout
* hostname resolution failure
* authentication failure
* authorization failure
* another PostgreSQL error

Do not infer a more specific root cause than the error supports.

---

### Step 2 — Identify the Failing Component

Determine which task or application attempted the connection.

This matters because network addresses may differ depending on whether the client runs:

* directly on the host
* inside a container
* inside another service environment

The same PostgreSQL deployment may be reached differently from different network contexts.

---

### Step 3 — Check Database Availability

Determine whether PostgreSQL is currently running and ready to accept connections.

Useful evidence includes:

* service state
* container state
* health status
* PostgreSQL startup logs
* successful connection attempts from other components

If PostgreSQL is unavailable, investigate service availability before modifying client credentials.

---

### Step 4 — Retrieve Current Connection Configuration

Inspect the configuration used by the failing application.

Relevant values may include:

* hostname
* port
* database name
* username
* connection URL structure

Credentials should be handled securely and should not be copied into the Knowledge Base.

Configuration must come from the current environment, not from historical incidents or hard-coded assumptions.

---

### Step 5 — Verify Network Context

Determine the relationship between the application and PostgreSQL.

Questions include:

* Is the application running on the host or in a container?
* Is PostgreSQL running on the host or in a container?
* Are both services on the same container network?
* Is the application using a host-side address from inside a container?
* Is it using a container-only service name from the host?
* Is the configured port internal or host-published?

This step is especially important when the error is `connection refused` or a hostname resolution failure.

---

### Step 6 — Test Reachability

Verify whether the application environment can reach the configured database host and port.

Interpret the result carefully:

```text
host cannot be resolved
→ investigate hostname or service discovery
```

```text
host resolves but connection times out
→ investigate routing, network policy, or availability
```

```text
connection is immediately refused
→ investigate service availability, listening port, or incorrect address
```

```text
server responds with authentication error
→ network connectivity is probably working; investigate authentication
```

---

### Step 7 — Investigate Authentication

Only after the PostgreSQL server is reachable should authentication become the primary focus.

Check:

* username
* credential source
* database name
* authentication configuration
* whether credentials were recently rotated or changed

An explicit PostgreSQL authentication error is stronger evidence of a credential problem than a generic connection failure.

---

## Symptom-to-Investigation Guide

| Symptom                            | Investigate First                                     | Possible Root Causes                                                       |
| ---------------------------------- | ----------------------------------------------------- | -------------------------------------------------------------------------- |
| `connection refused`               | service availability, hostname, port, network context | database stopped, wrong port, wrong address, container networking mismatch |
| connection timeout                 | network reachability                                  | routing, firewall, unavailable host, wrong address                         |
| hostname resolution failure        | hostname and service discovery                        | invalid hostname, wrong network context, DNS/service discovery failure     |
| authentication failure             | credentials and authentication configuration          | incorrect username/password, stale credentials, authentication rules       |
| permission denied after connecting | authorization                                         | missing privileges, incorrect database permissions                         |
| intermittent startup failures      | readiness                                             | database still starting, dependency startup race                           |

This table identifies investigation priorities, not guaranteed root causes.

---

## Recommended Actions by Root-Cause Category

### Database Not Running

* restore or restart the database service using the deployment's normal operational procedure
* inspect the reason the service stopped
* verify readiness before rerunning dependent pipeline tasks

---

### Database Still Starting

* wait for database readiness before dependent tasks connect
* use health or readiness checks where supported
* correct service startup ordering when repeated startup races occur

---

### Incorrect Hostname or Port

* retrieve the correct values from the current environment configuration
* update the application's connection configuration
* verify that the selected address is valid from the application's execution environment

Do not copy hostname or port values from a historical incident unless current configuration independently confirms them.

---

### Network Connectivity Failure

* verify both services are attached to the expected network
* verify routing and network policy
* verify the database address is reachable from the application
* correct host/container network addressing when necessary

---

### Incorrect Credentials

* verify the configured identity
* update stale or incorrect credentials through the appropriate secret or configuration mechanism
* avoid exposing credentials in logs or diagnostic reports

---

### Authentication Configuration Problem

* verify that the intended database user is allowed to connect
* verify the database and authentication rules
* correct authentication configuration only when runtime evidence confirms it is responsible for the failure

---

## Evidence-Based Diagnosis

A PostgreSQL connection symptom should not be treated as a complete root cause.

For example:

```text
Evidence:
connection refused
```

supports:

```text
The client could not establish a TCP connection to the configured database endpoint.
```

It does **not** by itself prove:

```text
the password is wrong
```

or:

```text
the hostname is wrong
```

or:

```text
the database service is stopped
```

Additional runtime evidence is required to distinguish these possibilities.

Prefer conclusions such as:

```text
The connection failed because the application was configured with an address
that was not reachable from its current network context.
```

only when configuration and connectivity evidence support that statement.

When evidence is incomplete, report the remaining possibilities and recommend the next investigation step instead of guessing.

---

## Important Cautions

### Connection Failure Is Not Authentication Failure

These failure classes occur at different stages.

A simplified connection sequence is:

```text
resolve host
    ↓
reach host and port
    ↓
establish connection
    ↓
authenticate
    ↓
access database
```

A failure early in this sequence should not automatically be explained by a problem that occurs later.

For example:

```text
connection refused
```

does not normally provide evidence of:

```text
wrong password
```

because authentication may never have been attempted.

---

### Historical Configuration Is Not Current Configuration

Historical incidents may demonstrate useful failure patterns such as:

```text
a container used an address intended for host-side access
```

The reusable knowledge is the pattern:

```text
host-side and container-side database addresses may differ
```

The reusable knowledge is **not** the historical hostname or port.

Current connection values must always be retrieved from the current deployment configuration.

---

### Do Not Hard-Code Deployment Values

This runbook must not define:

* current database hostname
* current database port
* current credentials
* Docker service names
* machine-specific paths

Those values belong to environment or deployment configuration.

The Knowledge Base should explain how to reason about those values, not what their current values are.

---

## Summary

When investigating a PostgreSQL connection failure:

```text
start from the exact runtime error
        ↓
identify the failing component
        ↓
check database availability
        ↓
retrieve current connection configuration
        ↓
reason about host/container network context
        ↓
test hostname and port reachability
        ↓
investigate authentication only if the server is reached
        ↓
state a root cause only when supported by evidence
```

The central principle is:

> Treat PostgreSQL connection errors as symptoms. Use runtime evidence and current environment configuration to determine the actual root cause.
