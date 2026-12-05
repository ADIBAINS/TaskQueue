# Changelog

## 2026-11-16 — maintenance review

Changes are separated by concern in the working tree; no commits were created.

- Startup: the repository required eight terminals and did not load root environment
  variables. Added `pnpm start` with `.env` loading, JWT preflight validation, signal
  forwarding, and sibling shutdown on service exit. Infrastructure and migrations remain
  prerequisites, documented in README.
- Environment: root `.env.example` was missing. Added documented configuration without
  copying the existing private `.env`. Removed the API's predictable fallback signing key.
- API reliability: Express 4 does not catch rejected async handlers. Forward rejections
  into structured JSON error middleware, including malformed JSON and oversized bodies.
- Validation: reject malformed idempotency keys, nonstring scheduling dates, invalid cron
  payload/priority/name values, and report malformed cron expressions as client errors.
- WebSocket reliability: caller-controlled or millisecond client IDs could collide and
  disconnect another subscription. Use random UUIDs; bound message size and subscriptions.
- Webhook security: arbitrary URLs and automatic redirects permitted outbound access to
  unintended services. Require explicit HTTPS origin allowlisting, disallow credentials,
  reject redirects, retain delivery timeout. Added eight destination-policy test cases.
  Trusted origins and network egress restrictions remain an operator responsibility.
- Documentation: docs were ignored by Git. Removed that ignore rule and added Excalidraw
  HLD/LLD files with SVG exports. Verified JSON type and unique element IDs programmatically;
  actual interactive import is unverified.

### Verification and remaining work

- Dependencies installed from frozen lockfile using the installed Node 26.8.1 toolchain;
  the system's active Node 26.13.1 pnpm shim is broken. Installation logged a sharp
  source-build warning about node-addon-api; actual native image processing is unverified.
- Final workspace build, tests, typecheck, and formatting lint passed after all edits.
- CLI help smoke test passed; eight new webhook policy cases passed. Redis integration tests require
  `RUN_REDIS_TESTS=true` and running Redis; ordinary tests skip that suite.
- Initial Docker access was blocked; passwordless sudo subsequently enabled live verification.
- No browser frontend exists. No new frontend or speculative product features were added;
  bespoke visual redesign, mobile walkthrough, and WCAG audit remain outstanding.
- This is not an exhaustive security certification. Remaining architecture concerns include
  non-atomic submission/idempotency, cancellation and worker execution races, DLQ publish
  consistency, public status/WebSocket access, cache expiry behavior, and durable outbox
  delivery. These require integration-backed changes rather than speculative patches.
- Workers remain simulated. Configure real implementations before production use.

## Live verification follow-up

- Fixed the migration script: it invoked a class-only module and silently did no work.
  Pointed it at run-migrate.ts. Applied migration 001 and verified a second run skipped it.
- Fixed CommonJS runtime resolution: shared exports only declared import entries while
  TypeScript emitted require calls. Added require exports, keeping types first.
- Corrected nonexistent Jaeger tag 1.62 to published 1.62.0 in both Compose files.
- Replaced the short local JWT secret with a generated value; existing local tokens must
  be renewed. The secret was not printed or committed.
- Fixed worker Redis head-of-line blocking: BLPOP now uses a separate connection so
  heartbeat, lifecycle, lock and metric commands are not delayed behind queue reads.
- Preserved maxRetries=0 with nullish defaults in DB row conversion and scheduling.
  Live verification asserts the first failure becomes DEAD with retryCount=1.
- Added an opt-in repeatable live verifier (`pnpm test:live`). Slowed polling after the
  initial verifier correctly triggered the API's 100-request/minute rate limiter.
- Removed Kafka startup warnings by explicitly selecting DefaultPartitioner and configuring
  idempotent producer retries; patched KafkaJS's negative throttle timer through pnpm's
  tracked patch mechanism. Docker copies patches before dependency installation.
- Renamed shared Vitest config to .mts to avoid Vite's deprecated CJS API warning.
- Host firewall blocks Docker bridge-to-host scraping. Added an optional Linux Compose
  host-network override and corresponding Grafana datasource; firewall rules were not changed.
- Launcher now builds and runs compiled services directly, avoiding watcher process trees
  during normal startup. Shutdown signals go directly to services with a ten-second deadline.
- Live suite passed: authentication and invalid input, email/image/data completion,
  PostgreSQL persistence, WebSocket delivery, sequential idempotency, cancellation beyond
  the scheduled time, zero-retry failure, manual retry, DLQ requeue and duplicate rejection,
  cron dispatch and disabling. Expected failure/DLQ warnings originate from deliberate tests.
- Build, ordinary tests, typecheck and formatting lint passed; all 14 shared tests passed
  with real Redis enabled. Infrastructure and the application remain running for inspection.
- Broad exactly-once and race guarantees remain outside these successful smoke scenarios;
  the architectural concerns listed above are not claimed resolved by this verification.

- A repeated live run reproduced a late RUNNING event overwriting DEAD after manual
  retry. Added guarded DB transitions under the existing row lock, rejected duplicate
  transitions and protected terminal states; cache writes use the persisted status.
  Added three transition-policy regression tests. This addresses backward state events;
  it does not establish global ordering or exactly-once processing across topics.
- Verified all six Prometheus scrape targets report up; Grafana datasource health is OK
  and all three provisioned dashboards are present.

### Final verification result

The complete live suite passed again after the transition fix (run
verification-1794816673540). The final application log contains no unexpected errors
or Node warnings; intentional invalid jobs produce expected DEAD/DLQ warnings.
Final build, workspace tests, typecheck and lint passed, including the new transition
regressions. Real-Redis shared tests passed 14/14. Services remain running; logs are at
/tmp/taskqueue-live-final.log. Live verification creates persistent test history and
leaves its cron definitions disabled. No existing volumes or data were deleted.
