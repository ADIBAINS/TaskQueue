import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { existsSync } from 'node:fs';
if (existsSync('.env')) process.loadEnvFile('.env');
const apiRequire = createRequire(new URL('../services/api-gateway/package.json', import.meta.url));
const notifierRequire = createRequire(
  new URL('../services/notifier/package.json', import.meta.url),
);
const jwt = apiRequire('jsonwebtoken');
const { Pool } = apiRequire('pg');
const { WebSocket } = notifierRequire('ws');
const token = jwt.sign({ sub: 'live-verification' }, process.env.JWT_SECRET, { expiresIn: '10m' });
const base = process.env.TASKQUEUE_API_URL || 'http://localhost:3000';
const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const run = `verification-${Date.now()}`;
const results = [];
async function request(method, path, body, status = 200, authenticated = true) {
  const response = await fetch(`${base}${path}`, {
    method,
    headers: {
      'Content-Type': 'application/json',
      ...(authenticated ? { Authorization: `Bearer ${token}` } : {}),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(15000),
  });
  const data = await response.json();
  assert.equal(response.status, status, `${method} ${path}: ${JSON.stringify(data)}`);
  return data;
}
async function until(check, description, timeout = 45000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    const result = await check();
    if (result) return result;
    await delay(1500);
  }
  throw new Error(`Timed out: ${description}`);
}
async function state(id, expected) {
  return until(
    async () => {
      const response = await fetch(`${base}/jobs/${id}`, {
        headers: { Authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(5000),
      });
      if (response.status === 404) return false;
      assert.equal(response.status, 200);
      const { job } = await response.json();
      return expected.includes(job.status) && job;
    },
    `${id} → ${expected.join('/')}`,
  );
}
async function submit(body) {
  return (await request('POST', '/jobs', body, 201)).job;
}
const sockets = [];
let cronId;
try {
  await request('GET', '/health', undefined, 200, false);
  await request('GET', '/jobs', undefined, 401, false);
  for (const body of [
    { type: 'unknown' },
    { type: 'email', priority: 0 },
    { type: 'email', payload: null },
    { type: 'email', idempotencyKey: 123 },
    { type: 'email', scheduledAt: 123 },
  ])
    await request('POST', '/jobs', body, 400);
  await request('POST', '/cron', { name: run, cronExpression: 'invalid', jobType: 'data' }, 400);
  results.push('Health, authentication, job validation, cron validation');
  for (const [type, payload] of [
    ['email', { to: 'test@example.com', subject: run }],
    ['image', { url: 'https://example.com/test.png', format: 'webp' }],
    ['data', { operation: 'validate' }],
  ]) {
    const job = await submit({
      type,
      payload,
      maxRetries: 5,
      scheduledAt: new Date(Date.now() + 5000).toISOString(),
    });
    await state(job.id, ['SCHEDULED']);
    const liveUrls = [
      process.env.TASKQUEUE_WS_URL || 'ws://localhost:3400',
      process.env.TASKQUEUE_WS_REPLICA_URL,
    ].filter(Boolean);
    const subscribers = await Promise.all(
      liveUrls.map(async (url) => {
        const { ticket } = await request('POST', `/jobs/${job.id}/watch-ticket`);
        const ws = new WebSocket(url, { headers: { Authorization: `Bearer ${ticket}` } });
        sockets.push(ws);
        const events = [];
        ws.on('message', (raw) => events.push(JSON.parse(raw.toString())));
        await once(ws, 'open');
        ws.send(JSON.stringify({ type: 'subscribe', jobId: job.id }));
        return { ws, events };
      }),
    );
    await state(job.id, ['SUCCESS']);
    const durable = await pool.query('SELECT status FROM jobs WHERE id=$1', [job.id]);
    assert.equal(durable.rows[0].status, 'SUCCESS');
    for (const { ws, events } of subscribers) {
      await until(
        () => events.some((e) => e.jobId === job.id && e.newStatus === 'SUCCESS'),
        'WebSocket completion',
      );
      ws.close();
    }
  }
  results.push('Email, image, data execution; PostgreSQL persistence; WebSocket completion');
  const key = `${run}-dedup`;
  const attempts = await Promise.all(
    Array.from({ length: 5 }, async () => {
      const response = await fetch(`${base}/jobs`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          type: 'data',
          payload: { operation: 'cleanup' },
          idempotencyKey: key,
        }),
        signal: AbortSignal.timeout(5000),
      });
      assert.ok([200, 201].includes(response.status));
      return { status: response.status, ...(await response.json()) };
    }),
  );
  const first = attempts.find((attempt) => attempt.status === 201).job;
  const duplicate = attempts.find((attempt) => attempt.status === 200);
  assert.equal(new Set(attempts.map((attempt) => attempt.job.id)).size, 1);
  await request('GET', `/jobs/${first.id}`, undefined, 401, false);
  assert.equal(duplicate.job.id, first.id);
  assert.equal(duplicate.deduplicated, true);
  await state(first.id, ['SUCCESS']);
  results.push('Concurrent idempotency and authenticated job status');
  const scheduled = await submit({
    type: 'data',
    payload: { operation: 'cleanup' },
    scheduledAt: new Date(Date.now() + 5000).toISOString(),
  });
  await state(scheduled.id, ['SCHEDULED']);
  await request('POST', `/jobs/${scheduled.id}/cancel`, {});
  await delay(6000);
  await state(scheduled.id, ['CANCELLED']);
  const audit = await pool.query(
    "SELECT count(*)::int AS count FROM audit_log WHERE job_id=$1 AND new_status='RUNNING'",
    [scheduled.id],
  );
  assert.equal(audit.rows[0].count, 0);
  results.push('Scheduled cancellation prevents execution');
  const failed = await submit({ type: 'email', payload: {}, maxRetries: 0 });
  const dead = await state(failed.id, ['DEAD']);
  assert.equal(dead.retryCount, 1, 'maxRetries=0 must stop after the first failed attempt');
  const dlq = await until(
    async () => (await request('GET', '/dlq')).entries.find((e) => e.job_id === failed.id),
    'DLQ entry',
  );
  await request('POST', `/jobs/${failed.id}/retry`, {});
  await until(
    async () =>
      (
        await pool.query(
          "SELECT count(*)::int AS count FROM audit_log WHERE job_id=$1 AND metadata->>'reason'='manual_retry'",
          [failed.id],
        )
      ).rows[0].count === 1,
    'manual retry',
  );
  await state(failed.id, ['DEAD']);
  const requeues = await Promise.all(
    Array.from({ length: 2 }, () =>
      fetch(`${base}/dlq/${dlq.id}/requeue`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(5000),
      }),
    ),
  );
  assert.deepEqual(requeues.map((response) => response.status).sort(), [200, 404]);
  const requeued = await requeues.find((response) => response.ok).json();
  assert.ok(requeued.newJobId);
  assert.notEqual(requeued.newJobId, failed.id);
  const requeuedDead = await state(requeued.newJobId, ['DEAD']);
  assert.equal(requeuedDead.retryCount, 3);
  results.push('Automatic and manual retries, DLQ, and concurrent requeue protection');
  const cron = await request(
    'POST',
    '/cron',
    {
      name: run,
      cronExpression: '*/2 * * * * *',
      jobType: 'data',
      payload: { operation: 'validate', verification: run },
    },
    201,
  );
  cronId = cron.cronJob.id;
  await until(
    async () =>
      (await pool.query('SELECT last_run FROM cron_jobs WHERE id=$1', [cronId])).rows[0].last_run,
    'cron execution',
  );
  await request('DELETE', `/cron/${cronId}`);
  assert.equal(
    (await pool.query('SELECT enabled FROM cron_jobs WHERE id=$1', [cronId])).rows[0].enabled,
    false,
  );
  results.push('Cron creation, dispatch and disabling');
  await request('GET', '/jobs');
  await request('GET', '/queues/stats');
  console.log(JSON.stringify({ passed: true, run, checks: results }, null, 2));
} finally {
  if (cronId) await request('DELETE', `/cron/${cronId}`).catch(() => {});
  for (const ws of sockets) ws.close();
  await pool.end();
}
