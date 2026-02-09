# Distributed Task Orchestration Platform

A horizontally scalable job queue system optimized for real-time processing with complex dependency graphs. This repository captures the architecture plus a runnable orchestration/worker demo that mirrors the target production design (Go orchestrator + Rust worker runtime).

## Goals

- Real-time orchestration for DAG-based workflows with retries and compensation.
- Strong consistency for coordinator state while maintaining high availability for workers.
- Full auditability and replayable event history.
- Observability-first platform with end-to-end tracing and metrics.

## High-Level Architecture

```
+-----------------+          +------------------+          +-------------------+
|  Client Apps    | <------> |  GraphQL / gRPC  | <------> | Orchestrator (Go) |
+-----------------+          +------------------+          +-------------------+
                                                                |        |
                                                                |        |
                                                     +----------+        +----------+
                                                     |                            |
                                              +-------------+             +---------------+
                                              | Event Store |             | Coordinator   |
                                              | (Postgres)  |             | State (etcd)  |
                                              +-------------+             +---------------+
                                                     |                            |
                                                     |                            |
                                                +---------+                  +---------+
                                                | Kafka   |                  | Redis   |
                                                +---------+                  +---------+
                                                     |
                                                     v
                                           +-------------------+
                                           | Worker Nodes      |
                                           | (Rust)            |
                                           +-------------------+
```

## Repository Layout

```
orchestrator/      # Go coordinator demo (HTTP API, DAG engine, event log)
worker/            # Rust worker demo (work-stealing scheduler prototype)
```

## Quick Start (Local Demo)

### Orchestrator (Go)

```bash
cd orchestrator

go run ./cmd/orchestrator
```

Example workflow submission:

```bash
curl -X POST http://localhost:8080/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "workflow": {
      "id": "demo-workflow",
      "tasks": [
        {"id": "task-a", "depends_on": []},
        {"id": "task-b", "depends_on": ["task-a"]},
        {"id": "task-c", "depends_on": ["task-a"]}
      ]
    }
  }'
```

Inspect the in-memory event log:

```bash
curl http://localhost:8080/events
```

### Worker (Rust)

```bash
cd worker

cargo run
```

## Core Components

### Orchestrator/Coordinator (Go)

- **Leader election & consensus**: Use etcd (Raft) for coordinator leader election and durable cluster membership state.
- **DAG execution engine**:
  - Performs topological ordering and maintains dependency status.
  - Uses a state machine per workflow instance (pending → running → completed/failed → compensated).
  - Implements retry with exponential backoff and circuit-breaking for flaky tasks.
  - Supports compensation tasks for saga-style workflows.
- **Event sourcing**:
  - All state transitions persisted to Postgres (temporal tables for history).
  - Kafka streams enable downstream consumers, observability pipelines, and replay.
- **API Layer**:
  - gRPC for internal services, GraphQL for external clients.

### Worker Nodes (Rust)

- **Work-stealing scheduler**:
  - Workers consume tasks from shard-local queues.
  - When idle, a worker steals from neighboring shards using randomized selection to avoid hotspots.
  - Uses lease-based task ownership to ensure fault tolerance.
- **Task execution runtime**:
  - Supports structured retry metadata, deadline propagation, and idempotency keys.
  - Emits structured events to Kafka and OTEL traces.

## Data Model (Event Sourcing)

- `workflow_started`
- `task_scheduled`
- `task_started`
- `task_completed`
- `task_failed`
- `task_retry_scheduled`
- `task_compensation_started`
- `task_compensation_completed`
- `workflow_completed`

Each event is immutable and versioned, enabling full replay for debugging or backfill scenarios.

## DAG Execution Flow

1. Client submits workflow definition + input.
2. Orchestrator validates DAG, performs topological sort.
3. Root tasks are enqueued and assigned to workers.
4. Workers execute tasks and emit completion/failure events.
5. Orchestrator unlocks dependent nodes when all parents succeed.
6. On failure, retries occur; if exhausted, compensation logic runs.

## Scheduling & Backpressure

- **Queue sharding** based on workflow ID hash to distribute load.
- **Dynamic throttling** when downstream systems signal backpressure.
- **Adaptive concurrency**: scheduler adjusts worker concurrency based on queue depth and latency.

## Distributed Systems Considerations

- **Split-brain prevention**: etcd quorum enforces a single active leader.
- **Network partitions**: workers use leases; if heartbeat expires, tasks are re-queued.
- **Clock drift**: rely on monotonic timers and server-side timestamps for event ordering.
- **Idempotency**: task execution keyed by deterministic ID; duplicate executions are safe.

## Observability

- **OpenTelemetry** for traces/logs/metrics.
- **Prometheus** for metrics collection.
- **Grafana** dashboards for SLA tracking.
- **Jaeger** for distributed tracing.

## Infrastructure

- **Kubernetes**: custom operator manages orchestrator and worker lifecycles.
- **Terraform**: IaC for cluster, database, and streaming setup.

## Next Steps

- Replace in-memory stores with Postgres + Kafka integrations.
- Add etcd-backed leader election and workflow locks.
- Implement gRPC API and GraphQL gateway.
- Introduce retry policies, compensation handlers, and backpressure signaling.
