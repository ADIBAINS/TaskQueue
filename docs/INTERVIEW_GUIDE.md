# Interview guide

This guide explains TaskQueue from first principles. Use it to prepare a project
walkthrough, answer architecture questions, and discuss implementation tradeoffs.

## Short pitch

TaskQueue is a TypeScript distributed task queue and worker-orchestration platform. It
accepts jobs through a REST API or CLI, schedules them by priority or time, dispatches them
to typed worker pools, persists lifecycle state, retries failures, exposes metrics, and
publishes real-time job updates.

A concise interview version:

> I built TaskQueue, a distributed job queue platform in TypeScript. It accepts jobs through
> a REST API or CLI, coordinates services through Kafka, uses Redis for queues, locks,
> delayed jobs, and fast state, persists durable state in PostgreSQL, and provides retries,
> dead-letter queue handling, cron jobs, metrics, tracing, WebSocket updates, and deployment
> assets.

## Problem being solved

Many backend systems need to run work that should not happen inside the user's HTTP
request. Examples include sending email, processing images, running data jobs, executing
scheduled cleanup tasks, retrying flaky integrations, or sending notifications.

If this work runs synchronously inside the API request:

- Users wait longer.
- Failed operations are harder to retry safely.
- Traffic spikes can overload the application.
- Long-running jobs are hard to observe and cancel.
- Operators have limited visibility into queue depth and failures.

TaskQueue separates job submission from job execution. A client submits work, receives a
job ID, and the platform handles scheduling, execution, retries, state tracking, and
operator controls.

## Main capabilities

- Submit jobs through REST API or CLI.
- Route jobs to typed worker queues: `email`, `image`, and `data`.
- Prioritize jobs from 1 to 5, where 1 is highest priority.
- Schedule jobs for the future.
- Retry failed jobs with exponential backoff and jitter.
- Move exhausted failures into a dead-letter queue.
- Define recurring cron jobs.
- Cancel jobs before execution starts.
- Watch live job status through WebSockets.
- Send terminal-state webhooks.
- Expose Prometheus metrics and Grafana dashboards.
- Deploy locally, on a single VM, or through Kubernetes/Helm assets.

The included email, image, and data workers are demonstrators. They validate payloads and
simulate execution. They do not send real emails, transform real image files, or run real
ETL workloads.

## Technology stack

| Area                       | Technology                  |
| -------------------------- | --------------------------- |
| Language/runtime           | TypeScript, Node.js         |
| Package management         | pnpm workspace              |
| API                        | Fastify                     |
| Event bus                  | Kafka                       |
| Queue/runtime coordination | Redis                       |
| Durable persistence        | PostgreSQL                  |
| Metrics                    | Prometheus, Grafana         |
| Tracing                    | OpenTelemetry, Jaeger       |
| Local deployment           | Docker Compose              |
| Production demo deployment | Docker Compose with Caddy   |
| Cluster deployment assets  | Kubernetes, Kustomize, Helm |
| CI/CD                      | GitHub Actions and GHCR     |

## Repository layout

```text
packages/shared/       Shared types, queue primitives, Kafka/Redis clients, metrics
services/api-gateway/  REST API and authentication boundary
services/scheduler/    Priority, delayed, retry, and cron scheduling
services/state-manager/ PostgreSQL persistence, Redis cache, audit log, DLQ
services/notifier/     WebSocket subscriptions and webhook delivery
services/metrics-exporter/
services/worker-*/     Email, image, and data worker implementations
services/cli/          taskqueue/tq command-line client
config/                Prometheus and Grafana provisioning
k8s/                   Kubernetes base manifests and overlays
helm/taskqueue/         Helm chart
deploy/                Production Compose, Caddy, scripts, systemd backup units
docs/                  User, architecture, API, CLI, operations, and deployment guides
```

## System architecture

TaskQueue splits responsibilities across independently deployable processes.

```text
CLI / REST clients
        |
        v
API Gateway
        |
        | job.submitted
        v
      Kafka ------------------------------+
        |                                  |
        v                                  |
Scheduler                                 |
  | priority heap                          |
  | Redis delayed sorted set               |
  v                                        |
Redis worker queues: queue:email/image/data
  |                                        |
  v                                        |
Workers                                   |
  | job.completed / job.failed             |
  +---------------------> Kafka            |
                              |             |
                              v             |
                       State Manager        |
                       PostgreSQL + Redis   |
                              |             |
                              | state-change|
                              +------> Kafka+
                                        |
                                        v
                                 Notifier
                                 WebSocket/webhook
```

The most important design split is:

- Kafka is the service-to-service event bus.
- Redis is the low-latency queue and coordination layer.
- PostgreSQL is the durable source of truth.

## Component responsibilities

### API Gateway

The API Gateway is the public HTTP boundary. It accepts job submissions and operator
commands, validates input, enforces JWT authentication on protected endpoints, applies
basic API hardening such as request-size limits and rate limiting, and publishes job events
to Kafka.

It also reads job lists, cron definitions, and dead-letter queue entries from PostgreSQL.
Fast single-job state lookup reads from Redis cache.

### Scheduler

The Scheduler consumes submitted jobs and decides when they should be placed on a worker
queue.

It handles:

- immediate jobs,
- delayed jobs,
- priority ordering,
- retry scheduling,
- cron dispatch,
- cancellation cleanup.

Immediate jobs enter an in-memory binary min-heap ordered by priority. Delayed and retry
jobs are stored in a Redis sorted set using the ready timestamp as the score. When a job is
ready, the Scheduler pushes it into a Redis list for the matching worker type.

The supplied Scheduler should run as one replica because the priority heap is process-local.
To scale the Scheduler horizontally, add leader election, queue partitioning, or move the
priority structure into a shared store.

### Workers

Each worker process owns one job type, such as email, image, or data. Workers block on their
Redis list, acquire a Redis owner lock for each job, mark the job as running, execute the
handler, and publish either completion or failure events.

Worker reliability features include:

- Redis job locks,
- owner-safe lock release,
- lock extension while a job is running,
- async semaphore-based concurrency limits,
- worker heartbeats,
- in-flight processing markers,
- orphaned-job recovery.

The system aims for at-least-once execution. A worker can crash after performing a side
effect but before publishing success. Because of this, production job handlers must be
idempotent.

### State Manager

The State Manager owns durable job lifecycle state. It creates job rows, persists state
transitions, maintains a Redis state cache, increments retry counts, writes audit-log
entries, and stores exhausted failures in the dead-letter queue.

PostgreSQL is the durable source of truth. Redis is used for fast status reads and runtime
coordination.

### Notifier

The Notifier consumes job state-change events and delivers updates to subscribed clients.
It supports WebSocket subscriptions by job ID and outbound webhooks on terminal states.

Subscriptions are process-local. Multiple Notifier replicas require sticky routing or a
shared subscription/fan-out layer.

### Metrics Exporter

The Metrics Exporter exposes aggregate queue and runtime metrics for Prometheus. Scheduler,
State Manager, and worker services also expose process-level metrics.

## Job lifecycle

Normal successful flow:

```text
PENDING -> QUEUED -> RUNNING -> SUCCESS
```

Delayed flow:

```text
PENDING -> SCHEDULED -> QUEUED -> RUNNING -> SUCCESS
```

Failure with retry:

```text
RUNNING -> FAILED -> SCHEDULED -> QUEUED -> RUNNING
```

Failure after retry budget is exhausted:

```text
RUNNING -> FAILED -> DEAD -> DLQ
```

Cancellation before execution:

```text
PENDING / SCHEDULED / QUEUED -> CANCELLED
```

Cancellation is not allowed after a job reaches `RUNNING`. That avoids pretending the
system can safely stop arbitrary side effects once execution has started.

## End-to-end job submission flow

Example CLI command:

```bash
taskqueue job submit email \
  --priority 1 \
  --max-retries 3 \
  --payload '{"to":"user@example.com","subject":"Welcome","body":"Hello"}'
```

End-to-end flow:

1. CLI sends a request to the API Gateway.
2. API Gateway verifies the JWT and validates the payload.
3. API Gateway publishes `job.submitted` to Kafka.
4. State Manager consumes the submission and creates a durable PostgreSQL job row.
5. Scheduler consumes the same submission event.
6. Scheduler either queues the job immediately or stores it as delayed.
7. Ready jobs are pushed to Redis worker lists such as `queue:email`.
8. A worker pulls the job with `BLPOP`.
9. The worker acquires a Redis lock and marks the job `RUNNING`.
10. The worker executes the handler.
11. The worker publishes `job.completed` or `job.failed`.
12. State Manager persists the new state and writes an audit record.
13. Notifier sends WebSocket or webhook updates.
14. Metrics are available through Prometheus/Grafana.

## Queue primitives

TaskQueue implements its queue primitives directly instead of using BullMQ or another queue
framework. This is useful to mention in interviews because it shows understanding of queue
internals.

Implemented primitives:

- Binary min-heap priority queue.
- Redis sorted-set delayed queue.
- Redis list worker queues.
- Redis distributed locks with owner-safe release.
- Async semaphore-based worker concurrency.
- Heartbeats and orphaned-job reclamation.
- Retry scheduling with exponential backoff and jitter.

## Priority and ordering

Priority values range from 1 to 5, where 1 is highest priority. The Scheduler heap orders
jobs by priority before dispatching them to worker queues.

Once jobs enter a Redis worker list, the list is FIFO. Equal-priority ordering in the heap
is not guaranteed to be stable.

## Retry behavior

Retry delay is approximately:

```text
1000ms × 2^retryCount + random(0..500ms)
```

The exponential part prevents aggressive retry loops. The jitter prevents many failed jobs
from retrying at exactly the same time.

When retries are exhausted, the job transitions to `DEAD` and is copied into the
dead-letter queue.

## Idempotency

Job submission supports an `idempotencyKey`. If a client retries a submission with the same
key within the deduplication window, the API returns the existing job instead of creating a
duplicate.

Example:

```bash
taskqueue job submit email \
  --idempotency-key welcome-user-123 \
  --payload '{"to":"user@example.com","subject":"Welcome","body":"Hello"}'
```

This protects against client retries and network duplication.

## Dead-letter queue

The dead-letter queue stores terminal failures after retry budget is exhausted. Operators
can inspect and requeue DLQ entries:

```bash
taskqueue dlq list
taskqueue dlq requeue <entry-id>
```

Requeue creates a new job from the DLQ entry and marks the DLQ entry as requeued.

## Cron jobs

TaskQueue supports recurring jobs:

```bash
taskqueue cron create nightly-cleanup '0 2 * * *' data \
  --priority 5 \
  --payload '{"operation":"cleanup"}'
```

Cron jobs reuse the normal job pipeline. That means they get the same persistence, retries,
metrics, and dead-letter behavior as manually submitted jobs.

## CLI as the main interface

The CLI is the primary user and operator interface because TaskQueue is infrastructure
software. A CLI is easier to automate from scripts, CI/CD, terminals, and operational
runbooks than a web dashboard.

Common commands:

```bash
taskqueue health
taskqueue job submit email --payload '{"to":"hello@example.com","subject":"Hi"}'
taskqueue job list
taskqueue job get <job-id>
taskqueue job watch <job-id>
taskqueue job cancel <job-id>
taskqueue job retry <job-id>
taskqueue queue stats
taskqueue cron list
taskqueue dlq list
```

Profile setup:

```bash
taskqueue profile use local
taskqueue config set api-url http://localhost:3000
taskqueue config set ws-url ws://localhost:3400
taskqueue auth login --secret "$JWT_SECRET"
```

If asked why not a web platform, a strong answer is:

> This is mainly an infrastructure and operator tool. The most valuable interface is a CLI
> because engineers can submit jobs, inspect queues, retry failures, script workflows, and
> use it in CI/CD. A web dashboard could be added later for visualization, but the CLI gives
> immediate operational value and is easier to automate.

## API surface

The API supports:

- `POST /jobs` to submit a job.
- `GET /jobs` to list jobs.
- `GET /jobs/:id` to inspect cached job state.
- `POST /jobs/:id/cancel` to cancel pre-execution jobs.
- `POST /jobs/:id/retry` to retry failed/dead jobs.
- `GET /queues/stats` to inspect queue statistics.
- `/cron` endpoints for recurring job definitions.
- `/dlq` endpoints for dead-letter queue operations.
- `GET /health` for process health.

Protected endpoints use HMAC JWTs through the `Authorization: Bearer <jwt>` header.

For production, tokens should normally be issued by an identity provider or internal auth
service instead of distributing the signing secret to users.

## Observability

TaskQueue includes:

- Prometheus metrics.
- Grafana dashboards.
- Jaeger tracing.
- service health endpoints.
- queue statistics.
- worker metrics.
- PostgreSQL audit logs.

This matters because background job systems are operationally sensitive. Operators need to
know queue depth, failure counts, retry patterns, processing latency, and worker health.

## Deployment model

The repository includes:

- local Docker Compose infrastructure,
- production Docker Compose for a single public demo VM,
- Caddy reverse proxy configuration,
- deploy/rollback/backup scripts,
- Kubernetes base manifests,
- Kustomize overlays,
- Helm chart,
- GitHub Actions CI/CD.

The recommended current demo deployment is one Ubuntu VM running
`docker-compose.production.yml`. Caddy exposes the API and WebSocket domains over HTTPS.
Kafka, Redis, PostgreSQL, metrics, Grafana, Prometheus, and Jaeger remain private.

CI/CD validates the code, builds service images, pushes them to GHCR, and can optionally
deploy over SSH to the VM.

## Local demo flow

From the repository root:

```bash
pnpm install
cp .env.example .env
docker compose up -d
pnpm --filter @taskqueue/state-manager migrate
```

Start services:

```bash
pnpm dev:state-manager
pnpm dev:scheduler
pnpm dev:api
pnpm dev:notifier
pnpm dev:metrics
pnpm dev:worker-email
pnpm dev:worker-image
pnpm dev:worker-data
```

Use the CLI:

```bash
pnpm taskqueue profile use local
pnpm taskqueue config set api-url http://localhost:3000
pnpm taskqueue auth login --secret "$JWT_SECRET"
pnpm taskqueue health
pnpm taskqueue job submit email \
  --payload '{"to":"hello@example.com","subject":"Hello","body":"Test"}'
pnpm taskqueue job list
pnpm taskqueue queue stats
```

## Strong interview answers

### Why use Kafka and Redis?

Kafka is used for durable service-to-service events. Redis is used for low-latency queue
mechanics, locks, delayed scheduling, heartbeats, and fast state cache. PostgreSQL remains
the durable source of truth.

### What delivery guarantee does the system provide?

The system targets at-least-once execution. Jobs can be retried or requeued after failures,
but handlers must be idempotent because exact-once side effects are not guaranteed.

### Why is the Scheduler single-replica?

The current Scheduler uses a process-local priority heap. Running multiple replicas without
coordination could cause inconsistent scheduling. To scale it horizontally, add leader
election, partition queues by type, or move priority scheduling into a shared atomic store.

### What was the hardest part?

The hardest part was lifecycle consistency across API, Kafka, Scheduler, Redis, workers,
State Manager, PostgreSQL, and Notifier. The design uses explicit job states, durable
persistence, Redis locks, heartbeats, orphan recovery, retries, and DLQ handling to make
state transitions observable and recoverable.

### Why is the CLI the main product surface?

TaskQueue is an infrastructure/operator tool. A CLI is easier to script, automate, use in
CI/CD, and include in runbooks. A web dashboard can be added later for visualization, but
the CLI is the fastest useful interface for engineers.

### How would you make it more production-ready?

- Replace simulated workers with real integrations.
- Add managed Kafka, Redis, and PostgreSQL with TLS/auth support.
- Add full identity-provider integration.
- Authenticate WebSocket subscriptions.
- Add leader election or shared scheduling for Scheduler scale-out.
- Replace Redis `KEYS` usage in large-keyspace paths with `SCAN`.
- Add stronger network policies, resource sizing, backups, restore tests, and SLOs.
- Add SSRF protections for user-supplied webhook URLs.

## Final summary

TaskQueue is a distributed background job platform. Clients submit jobs through a REST API
or CLI. Kafka carries lifecycle events between services. Scheduler handles priority,
delayed jobs, retries, and cron jobs. Redis acts as the fast queueing and coordination
layer. Workers execute typed jobs with locks, heartbeats, and concurrency control. State
Manager persists lifecycle state in PostgreSQL and updates Redis cache. Notifier sends
WebSocket and webhook updates. The platform includes metrics, tracing, DLQ handling, CLI
operations, Docker/Kubernetes deployment assets, and GitHub Actions CI/CD.
