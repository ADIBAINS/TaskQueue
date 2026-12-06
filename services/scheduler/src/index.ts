import { DispatchQueue } from './dispatch-queue.js';
import type { Producer, Consumer } from 'kafkajs';
import { CronExpressionParser } from 'cron-parser';
import {
  createLogger,
  rowToJob,
  createConsumer,
  getProducer,
  getRedisClient,
  publishMessage,
  WorkerQueue,
  KAFKA_TOPICS,
  createMetricsServer,
  formatMetrics,
  initTracing,
  shutdownTracing,
} from '@taskqueue/shared';
import type { KafkaConfig, RedisConfig, Job, EnqueuedJob, JobType } from '@taskqueue/shared';

const log = createLogger('scheduler');

export interface SchedulerConfig {
  kafka: KafkaConfig;
  redis: RedisConfig;
  metricsPort: number;
  databaseUrl?: string;
}

/** Maximum number of retry attempts before a job is sent to the DLQ. */
const DEFAULT_MAX_RETRIES = 3;

/** Base delay for exponential backoff in milliseconds. */
const BASE_RETRY_DELAY_MS = 1000;

/** Interval for checking the delayed queue for ready jobs. */
const DELAYED_CHECK_INTERVAL_MS = 500;

/** Interval for draining the priority queue into worker queues. */
const DRAIN_INTERVAL_MS = 200;

/** Maximum number of jobs to drain per cycle. */
const DRAIN_BATCH_SIZE = 100;

/**
 * Compute exponential backoff delay for a given retry count.
 * Formula: base * 2^retryCount with jitter.
 */
function getRetryDelay(retryCount: number): number {
  const base = BASE_RETRY_DELAY_MS * Math.pow(2, retryCount);
  const jitter = Math.random() * 500;
  return base + jitter;
}

/**
 * Main Scheduler service.
 * Consumes job.submitted from Kafka, queues jobs in an in-memory priority heap,
 * routes delayed jobs through Redis sorted sets, and dispatches ready jobs
 * to the appropriate worker queue with retry and DLQ support.
 */
export async function startScheduler(config: SchedulerConfig): Promise<void> {
  const producer = await getProducer(config.kafka);
  const redis = getRedisClient(config.redis);
  const dispatchQueue = new DispatchQueue(redis);
  const queues = {
    email: new WorkerQueue(redis, 'email'),
    image: new WorkerQueue(redis, 'image'),
    data: new WorkerQueue(redis, 'data'),
  };

  let consumer: Consumer;
  const pgPool = config.databaseUrl
    ? new (await import('pg')).Pool({ connectionString: config.databaseUrl, max: 4 })
    : undefined;

  // --- Kafka Consumer ---
  const handler = async ({
    message,
  }: {
    topic: string;
    message: { key?: Buffer | null; value?: Buffer | null };
  }) => {
    const job: Job = JSON.parse(message.value?.toString() ?? '{}');
    if (!job.id || job.dispatchId || !Object.hasOwn(queues, job.type)) return;
    const due = job.scheduledAt ? Date.parse(job.scheduledAt) : undefined;
    await dispatchQueue.add(job, due);
    if (due === undefined) {
      await publishMessage(producer, KAFKA_TOPICS.JOB_SCHEDULED, job.id, {
        jobId: job.id,
        scheduledAt: new Date().toISOString(),
      });
    }
  };

  const stateChangeHandler = async ({ message }: { message: { value?: Buffer | null } }) => {
    const { jobId, newStatus, failedJob, dispatchJob } = JSON.parse(
      message.value?.toString() ?? '{}',
    );
    if (dispatchJob) await dispatchQueue.add(dispatchJob);
    if (newStatus === 'CANCELLED') {
      await Promise.all(Object.values(queues).map((queue) => queue.remove(jobId)));
    }
    if (newStatus === 'FAILED') {
      const cached = failedJob ?? JSON.parse((await redis.get(`job:state:${jobId}`)) ?? 'null');
      if (cached && cached.retryCount < (cached.maxRetries ?? DEFAULT_MAX_RETRIES)) {
        await dispatchQueue.add(cached, Date.now() + getRetryDelay(cached.retryCount));
      }
    }
  };

  consumer = await createConsumer(
    config.kafka,
    'scheduler-group',
    [KAFKA_TOPICS.JOB_SUBMITTED, KAFKA_TOPICS.JOB_STATE_CHANGE],
    async (payload) => {
      if (payload.topic === KAFKA_TOPICS.JOB_SUBMITTED) {
        await handler(payload);
      } else if (payload.topic === KAFKA_TOPICS.JOB_STATE_CHANGE) {
        await stateChangeHandler(payload);
      }
    },
    true,
  );

  let draining = false;
  const drainer = setInterval(async () => {
    if (draining) return;
    draining = true;
    try {
      await dispatchQueue.promote();
      for (const raw of await dispatchQueue.ready(DRAIN_BATCH_SIZE)) {
        const { job }: EnqueuedJob = JSON.parse(raw);
        const key = `job:state:${job.id}`;
        let cached = await redis.get(key);
        if (!cached && pgPool) {
          const { rows } = await pgPool.query('SELECT * FROM jobs WHERE id = $1', [job.id]);
          if (rows[0]) {
            await redis.set(key, JSON.stringify(rowToJob(rows[0])), 'NX');
            cached = await redis.get(key);
          }
        }
        if (!cached) continue;
        const state: Job = JSON.parse(cached);
        if (
          ['CANCELLED', 'SUCCESS', 'DEAD'].includes(state.status) &&
          (!job.dispatchId || job.dispatchId === state.dispatchId)
        ) {
          await dispatchQueue.remove(raw);
          continue;
        }
        if ((job.dispatchId ?? job.id) !== (state.dispatchId ?? state.id)) continue;
        if ((job.retryCount ?? 0) < state.retryCount || state.status === 'RUNNING') {
          await dispatchQueue.remove(raw);
          continue;
        }
        if ((job.retryCount ?? 0) !== state.retryCount) continue;
        await publishMessage(producer, KAFKA_TOPICS.JOB_ASSIGNED, job.id, {
          jobId: job.id,
          workerType: job.type,
          priority: job.priority,
          assignedAt: new Date().toISOString(),
        });
        await publishMessage(producer, KAFKA_TOPICS.JOB_STATE_CHANGE, job.id, {
          jobId: job.id,
          previousStatus: state.status,
          newStatus: 'QUEUED',
          timestamp: new Date().toISOString(),
          correlationId: job.correlationId,
          dispatchId: job.dispatchId,
          retryCount: job.retryCount,
        });
        await dispatchQueue.dispatch(raw, job);
      }
    } catch (err) {
      log.error({ err }, 'Queue dispatch failed');
    } finally {
      draining = false;
    }
  }, DRAIN_INTERVAL_MS);

  log.info({ service: 'scheduler' }, 'Scheduler running');

  const metricsServer = createMetricsServer(config.metricsPort, 'scheduler', async () =>
    collectSchedulerMetrics(redis, dispatchQueue),
  );
  log.info({ metricsPort: config.metricsPort }, 'Scheduler metrics server started');

  // --- Cron Job Poller ---
  let cronPoller: NodeJS.Timeout | undefined;
  if (pgPool) {
    let polling = false;
    cronPoller = setInterval(async () => {
      if (polling) return;
      polling = true;
      try {
        const { rows } = await pgPool.query(
          `SELECT * FROM cron_jobs WHERE enabled
           AND (next_run IS NULL OR next_run <= now()) ORDER BY next_run LIMIT 100`,
        );
        for (const cron of rows) {
          const nextRun = CronExpressionParser.parse(cron.cron_expression).next().toDate();
          const now = new Date().toISOString();
          const job = {
            id: crypto.randomUUID(),
            type: cron.job_type,
            priority: cron.priority,
            status: 'PENDING',
            payload: cron.payload,
            retryCount: 0,
            maxRetries: 3,
            correlationId: crypto.randomUUID(),
            createdAt: now,
            updatedAt: now,
          };
          await pgPool.query(
            `WITH claimed AS (
               UPDATE cron_jobs SET last_run = now(), next_run = $1
               WHERE id = $2 AND enabled AND next_run IS NOT DISTINCT FROM $3::timestamptz
               RETURNING id
             )
             INSERT INTO submission_outbox (id, job) SELECT $4, $5 FROM claimed`,
            [nextRun, cron.id, cron.next_run, job.id, JSON.stringify(job)],
          );
        }
        const client = await pgPool.connect();
        try {
          await client.query('BEGIN');
          const pending = await client.query(
            'SELECT id, job FROM submission_outbox ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED',
          );
          for (const { id, job } of pending.rows) {
            await publishMessage(producer, KAFKA_TOPICS.JOB_SUBMITTED, id, job);
            await client.query('DELETE FROM submission_outbox WHERE id = $1', [id]);
          }
          await client.query('COMMIT');
        } catch (err) {
          await client.query('ROLLBACK');
          throw err;
        } finally {
          client.release();
        }
      } catch (err) {
        log.error({ err }, 'Cron or submission outbox polling failed');
      } finally {
        polling = false;
      }
    }, DELAYED_CHECK_INTERVAL_MS);

    log.info('Cron scheduler started');
  }

  // Graceful shutdown
  process.on('SIGTERM', async () => {
    log.info('Scheduler shutting down...');
    clearInterval(drainer);
    if (cronPoller) clearInterval(cronPoller);
    metricsServer.close();
    await consumer.disconnect();
  });
}

async function collectSchedulerMetrics(
  redis: ReturnType<typeof getRedisClient>,
  dispatchQueue: DispatchQueue,
): Promise<string> {
  const types: JobType[] = ['email', 'image', 'data'];
  const metrics: Array<{
    name: string;
    help: string;
    type: 'counter' | 'gauge' | 'histogram';
    value: number;
    labels?: Record<string, string>;
  }> = [];

  for (const type of types) {
    const [enqueued, dequeued, failed, depth] = await Promise.all([
      redis.get(`metrics:${type}:enqueued`),
      redis.get(`metrics:${type}:dequeued`),
      redis.get(`metrics:${type}:failed`),
      redis.llen(`queue:${type}`),
    ]);

    const labels = { queue: type };
    metrics.push(
      {
        name: 'taskqueue_queue_depth',
        help: 'Queue depth per type',
        type: 'gauge',
        value: depth || 0,
        labels,
      },
      {
        name: 'taskqueue_jobs_enqueued_total',
        help: 'Total enqueued',
        type: 'counter',
        value: parseInt((enqueued as string) || '0', 10),
        labels,
      },
      {
        name: 'taskqueue_jobs_dequeued_total',
        help: 'Total dequeued',
        type: 'counter',
        value: parseInt((dequeued as string) || '0', 10),
        labels,
      },
      {
        name: 'taskqueue_jobs_failed_total',
        help: 'Total failed',
        type: 'counter',
        value: parseInt((failed as string) || '0', 10),
        labels,
      },
    );
  }

  metrics.push(
    {
      name: 'taskqueue_priority_queue_depth',
      help: 'Active priority queue depth',
      type: 'gauge',
      value: await dispatchQueue.size(),
    },
    {
      name: 'taskqueue_delayed_queue_depth',
      help: 'Delayed jobs waiting',
      type: 'gauge',
      value: await dispatchQueue.delayedSize(),
    },
    {
      name: 'taskqueue_scheduler_uptime_seconds',
      help: 'Scheduler uptime',
      type: 'gauge',
      value: process.uptime(),
    },
  );

  return formatMetrics(metrics);
}

// Self-invocation entrypoint
initTracing('scheduler', process.env.OTLP_ENDPOINT);
process.on('SIGTERM', () => {
  shutdownTracing().catch(() => {});
});

const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || 'localhost:29092').split(',');
const REDIS_HOST = process.env.REDIS_HOST || 'localhost';
const REDIS_PORT = parseInt(process.env.REDIS_PORT || '6379', 10);

startScheduler({
  kafka: { brokers: KAFKA_BROKERS, clientId: 'scheduler' },
  redis: { host: REDIS_HOST, port: REDIS_PORT },
  metricsPort: 3200,
  databaseUrl: process.env.DATABASE_URL,
});
