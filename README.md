# TaskQueue

TaskQueue is a TypeScript distributed task queue and worker-orchestration platform. It
accepts jobs through a REST API or CLI, prioritizes and schedules them, dispatches them to
specialized worker pools, persists lifecycle state, and publishes live updates through
WebSockets.

The included email, image, and data workers validate payloads and simulate execution,
including intermittent failures. You can use them to exercise scheduling, retries, and
recovery locally. To connect an external service, replace the corresponding worker handler.

[Installation](#installation) · [Usage](#usage) · [High-level design](#high-level-design-hld) · [Low-level design](#low-level-design-lld) · [Operations](docs/OPERATIONS.md)

## Installation

Use Node.js 20.12 or newer, pnpm 10.15.1 (used for local verification), Docker, and
Docker Compose v2. Run the following in Bash. If you already have a checkout, start
from its root and keep your existing `.env`.

```bash
git clone https://github.com/ADIBAINS/TaskQueue.git
cd TaskQueue
pnpm install --frozen-lockfile
cp -n .env.example .env
```

Generate a local signing secret with `openssl rand -hex 32` and paste the result into
the empty `JWT_SECRET=` field in `.env`. The remaining connection settings in the example
match the local Compose stack.

```bash
set -a
source .env
set +a
docker compose up -d
docker compose ps -a
```

Wait for PostgreSQL, Redis, and Kafka to report healthy and for the one-shot
`kafka-init` container to exit with code 0. Then apply the schema and start the services.

```bash
pnpm --filter @taskqueue/state-manager migrate
pnpm start
```

Compose runs the infrastructure and observability tools. `pnpm start` builds and runs
the eight application processes on the host. Keep this terminal open. To stop the
stack, press Ctrl+C and run `docker compose down`. For individual service watch commands
and startup troubleshooting, see the [local development guide](docs/STARTUP.md).

## Usage

Open a second terminal in the repository root. The CLI signs a local development token
with the same secret the gateway uses. The health command checks the gateway process.

```bash
set -a
source .env
set +a
pnpm taskqueue profile use local
pnpm taskqueue config set api-url http://localhost:3000
pnpm taskqueue config set ws-url ws://localhost:3400
pnpm taskqueue auth login
pnpm taskqueue health
```

Submit a high-priority email job. Copy the returned `job.id` into the next block.

```bash
pnpm taskqueue job submit email --priority 1 \
  --payload '{"to":"hello@example.com","subject":"Hello","body":"Test message"}'
```

```bash
JOB_ID='<paste job.id here>'
pnpm taskqueue job watch "$JOB_ID"
pnpm taskqueue job get "$JOB_ID"
pnpm taskqueue job list --type email --limit 10
pnpm taskqueue queue stats
```

A successful run ends in `SUCCESS`. If an immediate lookup misses the job, give the
state manager a moment to consume the submission. To inspect the same job over HTTP,
run `curl "http://localhost:3000/jobs/$JOB_ID"`.

| To… | Run |
| --- | --- |
| Schedule a one-off cleanup | `pnpm taskqueue job submit data --schedule '<future ISO-8601 timestamp>' --payload '{"operation":"cleanup"}'` |
| Run cleanup daily at 02:00 in the scheduler's timezone | `pnpm taskqueue cron create nightly-cleanup '0 2 * * *' data --payload '{"operation":"cleanup"}'` |
| Stop a recurring job | `pnpm taskqueue cron disable <cron-id>` |
| Cancel a job before execution | `pnpm taskqueue job cancel <job-id>` |
| Inspect exhausted jobs | `pnpm taskqueue dlq list` |
| Submit a fresh copy of a dead-lettered job | `pnpm taskqueue dlq requeue <entry-id>` |

## High-level design (HLD)

![TaskQueue services and their connections through Kafka, Redis, and PostgreSQL](docs/hld.svg)

A client submits a job to the API gateway. The gateway publishes `job.submitted` to
Kafka, where the scheduler and state manager consume it independently. The scheduler
dispatches work through Redis. The state manager records the job and its transitions
in PostgreSQL. Workers publish outcomes back to Kafka, and the notifier delivers
state changes to WebSocket subscribers and configured webhooks.

| Component        | Responsibility                                            | Default port |
| ---------------- | --------------------------------------------------------- | -----------: |
| API Gateway      | REST API, JWT auth, rate limiting                         |         3000 |
| Scheduler        | Priority, delayed jobs, retries, cron dispatch            |         3200 |
| State Manager    | PostgreSQL persistence, Redis state cache, audit log, DLQ |         3300 |
| Notifier         | WebSocket subscriptions and outbound webhooks             |         3400 |
| Metrics Exporter | Aggregated Prometheus metrics                             |         3500 |
| Email Worker     | Simulated email execution                                 |         3600 |
| Image Worker     | Simulated image execution                                 |         3601 |
| Data Worker      | Simulated data/ETL execution                              |         3602 |
| CLI              | Operator and client interface (`taskqueue` / `tq`)        |          n/a |

Infrastructure dependencies are Kafka, Redis, and PostgreSQL. Prometheus, Grafana, and
Jaeger are included for local observability.

[Editable HLD diagram](docs/hld.excalidraw)

## Low-level design (LLD)

![TaskQueue modules, REST contracts, database tables, and job sequences](docs/lld.svg)

| Stage | Implementation |
| --- | --- |
| Accept | The gateway validates the request and uses the job ID as the Kafka message key. An optional idempotency key lets a client repeat a submission for 24 hours. |
| Schedule | Immediate jobs enter a process-local binary min-heap (1 is highest priority, 5 is lowest). Future jobs and retries wait in the Redis sorted set `delayed:scheduler` until due. |
| Dispatch | The scheduler appends ready jobs to `queue:email`, `queue:image`, or `queue:data`. Each list is FIFO, so priority applies while a job is in the heap. |
| Execute | A worker uses `BLPOP` on its list. A semaphore bounds concurrency and a renewable Redis owner lock guards execution. Processing markers let workers reclaim abandoned jobs. |
| Record | The state manager maintains the durable `jobs` and `audit_log` tables and a one-hour Redis status cache. The API reads single-job lookups from the cache and job lists from PostgreSQL. |
| Recover | A retryable failure enters `FAILED` and returns to the delayed queue with exponential backoff and jitter. When the failure count reaches the configured limit, the state manager marks the job `DEAD` and writes a `dlq` entry. |

The usual path is `PENDING → QUEUED → RUNNING → SUCCESS`. Delayed jobs pass through
`SCHEDULED`. A client can cancel a job while it is pending, scheduled, or queued.
A worker can lose its lock after an external side effect, so handlers must tolerate
repeated execution. Worker pools scale by type. The scheduler's in-memory heap assumes
one scheduler replica, and each notifier keeps its own WebSocket subscriptions.

[Editable LLD diagram](docs/lld.excalidraw) · [Queue primitives](packages/shared/src/queue/) · [Database schema](services/state-manager/migrations/001_core_tables.sql) · [Architecture guide](docs/ARCHITECTURE.md)

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — components, data flow, state transitions, storage,
  retries, and failure handling
- [Interview guide](docs/INTERVIEW_GUIDE.md) — project walkthrough, design decisions,
  tradeoffs, limitations, and interview answers
- [CLI guide](docs/CLI.md) — installation, profiles, authentication, every command, JSON
  output, and shell completion
- [API reference](docs/API.md) — REST endpoints, payloads, authentication, WebSockets, and
  worker payload formats
- [Local development](docs/STARTUP.md) — prerequisites, startup order, tests, verification,
  observability, and troubleshooting
- [Operations](docs/OPERATIONS.md) — metrics, logs, tracing, backups, DLQ handling, and
  operational procedures
- [Deployment](docs/DEPLOYMENT.md) — Docker images, Helm, Kustomize, external dependencies,
  single-VM public demo, CI/CD, secrets, and production readiness

## Common development commands

```bash
pnpm typecheck
pnpm test
pnpm lint
pnpm build

# Redis-backed delayed-queue integration tests
RUN_REDIS_TESTS=true REDIS_URL=redis://localhost:6379 \
  pnpm --filter @taskqueue/shared test

# CLI help
pnpm taskqueue --help
```

## Local URLs

| Service    | URL                    | Notes                                     |
| ---------- | ---------------------- | ----------------------------------------- |
| API        | http://localhost:3000  | `/health`, `/jobs`, `/queues/stats`       |
| Grafana    | http://localhost:3001  | `admin` / `admin` for local use           |
| Prometheus | http://localhost:9090  | Local metrics                             |
| Jaeger     | http://localhost:16686 | Traces when `OTLP_ENDPOINT` is configured |
| WebSocket  | ws://localhost:3400    | Job update subscriptions                  |

## Public demo deployment

The recommended demo deployment is one Ubuntu VM running
`docker-compose.production.yml`. Caddy exposes only the HTTPS API and WebSocket domains;
Kafka, Redis, PostgreSQL, metrics, Grafana, Prometheus, and Jaeger remain private.

```bash
/opt/taskqueue/deploy/scripts/deploy.sh '<commit-sha>'
```

GitHub Actions builds immutable GHCR images and can deploy them over SSH with automatic
health verification and rollback. See [Deployment](docs/DEPLOYMENT.md) for host
provisioning, DNS, secrets, backups, firewall rules, and required GitHub secrets.

## Repository layout

```text
packages/shared/       Shared types, queue primitives, Kafka/Redis clients, metrics
services/api-gateway/  REST API
services/scheduler/    Scheduling, retries, delayed jobs, cron
services/state-manager/ Persistence, cached state, migration runner
services/notifier/     WebSocket and webhook notifications
services/metrics-exporter/
services/worker-*/     Worker implementations
services/cli/          taskqueue/tq command-line client
config/                Prometheus and Grafana provisioning
k8s/                   Base manifests and staging/production overlays
helm/taskqueue/         Helm chart
docs/                  User, architecture, operations, and deployment guides
```

## Important production limitations

Before production deployment:

- Replace simulated worker implementations.
- Supply managed or highly available Kafka, Redis, and PostgreSQL.
- Replace example secrets and remove credentials from values/manifests.
- Add TLS and authentication for infrastructure connections.
- Define network policies, ingress, certificates, resource sizing, disruption budgets, and
  backup/restore procedures.
- Review webhook destination controls; user-supplied URLs require SSRF protections in
  untrusted environments.
- Verify your Prometheus Operator and KEDA CRDs are installed before applying manifests
  that use them.

The deployment assets assume those platform-level dependencies already exist; they do not
install production Kafka, Redis, PostgreSQL, ingress, or certificate management.

## Maintenance review (2026-11-16)

See [CHANGELOG](CHANGELOG.md) for fixes, verification, and remaining limitations.

Webhook destinations require `WEBHOOK_ALLOWED_ORIGINS` containing exact trusted HTTPS
origins. Redirects are rejected. Operators must only allow origins they control and enforce
network egress policy to prevent DNS rebinding to private infrastructure.

## Live verification

The local stack was exercised with Node 26.8.1 and pnpm 10.15.1. If the active
mise Node version has no pnpm, select a version with pnpm installed first.

On Linux hosts whose firewall blocks Docker bridge access to host metrics, use:

```bash
sudo docker compose -f docker-compose.yml -f docker-compose.host.yml up -d --wait
```

The override runs Prometheus and Grafana on the host network at ports 9090 and
3001; it leaves firewall rules unchanged. Use the same two `-f` flags for subsequent
Compose operations. The normal Compose configuration remains available for other hosts.

After migrations and `pnpm start`, run `pnpm test:live`. This opt-in verifier uses the
root `.env`, creates isolated jobs and a cron definition, checks REST validation,
authentication, all three worker types, durable state, WebSocket delivery, sequential
idempotency, cancellation, retry, DLQ requeue, and cron dispatch/disabling. It leaves
job/audit records for inspection and disables its cron definition. Run it only against
a development database; no real worker integrations should be configured.

The KafkaJS dependency patch clamps an expired throttle deadline to zero before scheduling
a timer, avoiding negative-timeout warnings on recent Node versions. Docker builds copy
this patch before installing dependencies. Remove it when upgrading to a version with
the upstream fix.
