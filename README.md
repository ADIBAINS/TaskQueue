# TaskQueue

TaskQueue is a TypeScript distributed task queue and worker-orchestration platform. It
accepts jobs through a REST API or CLI, prioritizes and schedules them, dispatches them to
specialized worker pools, persists lifecycle state, and publishes live updates through
WebSockets.

**TaskQueue Studio** builds PWA starter kits, resizes images, cleans CSV files, and
queues email through SMTP. The legacy CLI examples for email, data and URL-based
image jobs still simulate execution.

[Installation](#installation) · [Usage](#usage) · [High-level design](#high-level-design-hld) · [Low-level design](#low-level-design-lld)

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
stack, press Ctrl+C and run `docker compose down`.

## Usage

### Project studio

After installing dependencies, setting up `.env` and running `pnpm build`, use
`./tq studio` in place of the Compose, migration and start commands above.
Open [TaskQueue Studio](http://127.0.0.1:3000/console/) when the gateway starts.
Press Ctrl+C to stop the app, then run `docker compose --profile studio stop` to stop infrastructure and the test inbox.
Rebuild after source changes.

- **PWA kit** — Upload a square logo, enter your project's name and choose a theme
  color. Download the ZIP from Recent jobs. Its README explains how to add the
  manifest, icons and offline fallback to your existing web app. Merge changes
  if your project already has a service worker.
- **Resize** — Choose maximum dimensions and export a JPEG, PNG, WebP or AVIF.
  The worker preserves aspect ratio and never enlarges smaller images.
- **CSV** — Upload a UTF-8 file with named headers, choose a separator, and optionally
  remove duplicates. Download cleaned CSV and a JSON report with rejected records
  and missing values. The limits are 2 MiB, 200 columns, and 20,000 data records.
  The output escapes spreadsheet formula prefixes.
- **Email** — Queue a plain-text test message and open the Mailpit inbox. The local
  Studio launcher binds the inbox and SMTP ports to loopback. For delivery through
  your own SMTP server, set `TASKQUEUE_SMTP_URL` and `TASKQUEUE_SMTP_FROM` in both
  the API gateway and email worker environments. SMTP retries can deliver duplicates.
- **Recent jobs** — Filter the latest 30 jobs by type and status. Select a job to
  inspect its ID, timing, retries, and error details.
- **Install Studio** — Use Install app when offered or your browser's install menu.
  The public shell works offline. Processing and downloads need a running backend.
  Installing another project requires serving that project's files separately.

Image uploads accept PNG, JPEG and WebP up to 8 MiB and 32 megapixels. Redis holds inputs
for one hour and results up to 16 MiB for 24 hours. Job metadata remains in the queue
history. All authenticated users share this workspace and can download its outputs.
Use trusted files on a private deployment. The local launcher enables
`TASKQUEUE_LOCAL_CONSOLE=1` and binds the gateway to loopback. Local processes can
obtain 15-minute tokens. Production disables local sign-in. To access Studio on a phone
use an HTTPS deployment with bearer authentication.

### CLI

From the repository root, run `./tq submit` to enter a job interactively.
For repeatable commands, pass fields directly without writing JSON.

```bash
./tq submit email --to hello@example.com --subject "Hello" --body "Test message"
./tq submit data --operation validate
./tq submit data --operation export --limit 500
./tq jobs
./tq status <job-id>
./tq watch <job-id>
./tq stats
```

The CLI uses the local session when the gateway enables `TASKQUEUE_LOCAL_CONSOLE=1`.
Remote profiles use a bearer token. The longer `job` commands and JSON output remain available.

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

```mermaid
flowchart TD
    Client["CLI or REST client"] -->|POST /jobs| API["API gateway"]
    API -->|job.submitted| K[("Kafka")]
    K -->|submissions and retry events| S["Scheduler"]
    S -->|dispatch by type| Q[("Redis worker queues")]
    Q -->|dequeue| W["Email, image, and data workers"]
    W -->|execution outcomes| K
    K -->|submissions and outcomes| M["State manager"]
    M -->|persist transitions| DB[("PostgreSQL")]
    M -->|cache current status| R[("Redis state cache")]
    M -->|job.state-change| K
    K -->|state changes| N["Notifier"]
    N -->|WebSocket or webhook| U["Subscribers"]
```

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

The worker queues and state cache share a Redis instance. The metrics exporter reads queue depths and counters from that instance.

## Low-level design (LLD)

```mermaid
flowchart TD
    I["Immediate submission"] --> H["Redis priority sorted set"]
    D["Scheduled submission"] --> Z[("DelayedQueue · Redis sorted set")]
    Z -->|promote due jobs every 200 ms| H
    H -->|up to 100 jobs every 200 ms| Q[("WorkerQueue · FIFO list per type")]
    Q -->|Atomic claim| W["Worker runner · renew lease and execute"]
    W -->|job.completed via Kafka| OK["State manager records SUCCESS"]
    W -->|job.failed via Kafka| B{"Next failure count reaches maxRetries?"}
    B -->|Yes| DLQ["State manager records DEAD and adds a DLQ entry"]
    B -->|No| F["State manager records FAILED"]
    F -->|job.state-change via Kafka| S["Scheduler computes backoff with jitter"]
    S -->|store retry due time| Z
```

| Stage | Implementation |
| --- | --- |
| Accept | The gateway validates the request and uses the job ID as the Kafka message key. An optional idempotency key reserves the same job ID for repeated submissions. |
| Schedule | Immediate jobs enter a Redis sorted set (1 is highest priority, 5 is lowest). Future jobs and retries move to the ready set when they are due. |
| Dispatch | The scheduler appends ready jobs to `queue:email`, `queue:image`, or `queue:data`. Each list is FIFO, so priority applies before a job enters the worker list. |
| Execute | A worker atomically moves a job from its list into a renewable processing lease. A semaphore bounds concurrency. |
| Record | The state manager persists transitions and their Kafka offsets together. Redis keeps active state and caches terminal state for one hour. The API falls back to PostgreSQL when the cache is empty. |
| Recover | A retryable failure enters `FAILED` and returns to the delayed queue with exponential backoff and jitter. When the failure count reaches the configured limit, the state manager marks the job `DEAD` and writes a `dlq` entry. |

The usual path is `PENDING → QUEUED → RUNNING → SUCCESS`. Delayed jobs pass through
`SCHEDULED`. A client can cancel a job while it is pending, scheduled, or queued.
Delivery is at least once. A worker can lose its lease after an external side effect,
so handlers must tolerate repeated execution. Expired leases return to their original
worker queue. Each notifier receives status updates through Redis Pub/Sub
and forwards them to its local WebSocket clients.

[Queue primitives](packages/shared/src/queue/) · [State transitions](services/state-manager/src/transitions.ts) · [Database schema](services/state-manager/migrations/001_core_tables.sql)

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

Job status requires a bearer JWT. To watch a job, call `POST /jobs/:id/watch-ticket`
with the JWT, then use the returned ticket as the bearer credential on the WebSocket
upgrade. Tickets expire after 30 seconds and authorize one connection for the selected job.

## Public demo deployment

The recommended demo deployment is one Ubuntu VM running
`docker-compose.production.yml`. Caddy exposes only the HTTPS API and WebSocket domains;
Kafka, Redis, PostgreSQL, metrics, Grafana, Prometheus, and Jaeger remain private.

```bash
/opt/taskqueue/deploy/scripts/deploy.sh '<commit-sha>'
```

GitHub Actions builds immutable GHCR images and can deploy them over SSH with automatic
health verification and rollback. The [deployment scripts](deploy/scripts/) handle provisioning, backups, and rollback.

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
authentication, all three worker types, durable state, WebSocket delivery, concurrent
idempotency, cancellation, retry, DLQ requeue, and cron dispatch/disabling. It leaves
job/audit records for inspection and disables its cron definition. Run it only against
a development database; no real worker integrations should be configured.

The KafkaJS dependency patch clamps an expired throttle deadline to zero before scheduling
a timer, avoiding negative-timeout warnings on recent Node versions. Docker builds copy
this patch before installing dependencies. Remove it when upgrading to a version with
the upstream fix.
