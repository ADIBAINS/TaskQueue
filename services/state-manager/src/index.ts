import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import {
  createLogger,
  createConsumer,
  getProducer,
  publishMessage,
  KAFKA_TOPICS,
  getRedisClient,
  createMetricsServer,
  formatMetrics,
  initTracing,
  shutdownTracing,
} from '@taskqueue/shared';
import type { KafkaConfig, RedisConfig, Job } from '@taskqueue/shared';
import {
  initDB,
  createJob,
  updateJobStatus,
  getJob,
  resetJobForRetry,
  getPool,
  addToDLQ,
} from './db.js';
import { RedisStateStore } from './redis-state.js';

const log = createLogger('state-manager');
type Logger = ReturnType<typeof createLogger>;

export interface StateManagerConfig {
  kafka: KafkaConfig;
  redis: RedisConfig;
  databaseUrl: string;
  metricsPort: number;
}

/**
 * Main State Manager service.
 * Consumes job.submitted from Kafka, creates jobs in PostgreSQL,
 * and emits job.state-change events back to Kafka.
 */
export async function startStateManager(config: StateManagerConfig): Promise<void> {
  initDB(config.databaseUrl);

  const redis = getRedisClient(config.redis);
  const stateStore = new RedisStateStore(redis);
  const producer = await getProducer(config.kafka);

  log.info('State Manager started, consuming job.submitted...');

  await createConsumer(
    config.kafka,
    'state-manager-group',
    [
      KAFKA_TOPICS.JOB_SUBMITTED,
      KAFKA_TOPICS.JOB_COMPLETED,
      KAFKA_TOPICS.JOB_FAILED,
      KAFKA_TOPICS.JOB_STATE_CHANGE,
    ],
    async ({ topic, partition, message }) => {
      const value = JSON.parse(message.value?.toString() ?? '{}');
      const key = [topic, partition, message.offset];
      const client = await getPool().connect();
      let effect: StateEffect;
      try {
        await client.query('BEGIN');
        const replay = await client.query<{ effect: StateEffect }>(
          `SELECT effect FROM state_manager_events
           WHERE topic = $1 AND partition = $2 AND kafka_offset = $3`,
          key,
        );
        if (replay.rows[0]) {
          effect = replay.rows[0].effect;
        } else {
          effect = await applyEvent(client, topic, value);
          await client.query('INSERT INTO state_manager_events VALUES ($1, $2, $3, $4)', [
            ...key,
            JSON.stringify(effect),
          ]);
        }
        await client.query('COMMIT');
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      } finally {
        client.release();
      }
      if (effect.job) {
        const stateClient = await getPool().connect();
        try {
          await stateClient.query('BEGIN');
          const latest = await getJob(effect.job.id, stateClient);
          if (latest) await stateStore.setJobState(latest.id, latest);
          await stateClient.query('COMMIT');
        } catch (err) {
          await stateClient.query('ROLLBACK');
          throw err;
        } finally {
          stateClient.release();
        }
      }
      if (effect.event && effect.job) {
        await publishMessage(producer, KAFKA_TOPICS.JOB_STATE_CHANGE, effect.job.id, effect.event);
      }
    },
    true,
  );

  log.info({ service: 'state-manager' }, 'State Manager running');

  const metricsServer = createMetricsServer(config.metricsPort, 'state-manager', async () =>
    collectStateManagerMetrics(redis, stateStore),
  );
  log.info({ metricsPort: config.metricsPort }, 'State Manager metrics server started');
}

interface StateEffect {
  job?: Job;
  event?: Record<string, unknown>;
}

async function applyEvent(
  client: PoolClient,
  topic: string,
  value: Record<string, unknown>,
): Promise<StateEffect> {
  const submitted = topic === KAFKA_TOPICS.JOB_SUBMITTED;
  const id = (submitted ? value.id : value.jobId) as string;
  if (!id) return {};
  if (
    topic === KAFKA_TOPICS.JOB_STATE_CHANGE &&
    !['SCHEDULED', 'QUEUED', 'RUNNING', 'CANCELLED'].includes(String(value.newStatus))
  )
    return {};

  const existing = await getJob(id, client);
  let job: Job | null;
  if (submitted) {
    if (!existing) {
      const submittedJob = value as unknown as Job;
      job = await createJob(client, {
        ...submittedJob,
        status: submittedJob.scheduledAt ? 'SCHEDULED' : 'PENDING',
      });
    } else if (
      typeof value.dispatchId === 'string' &&
      value.dispatchId !== existing.dispatchId &&
      value.previousDispatchId === (existing.dispatchId ?? id) &&
      ['FAILED', 'DEAD'].includes(existing.status)
    ) {
      job = await resetJobForRetry(client, id, value.dispatchId);
    } else {
      return {};
    }
    if (!job) return {};
    return {
      job,
      event: {
        jobId: job.id,
        previousStatus: null,
        newStatus: job.status,
        timestamp: job.updatedAt,
        correlationId: job.correlationId,
        dispatchId: job.dispatchId,
        ...(job.dispatchId ? { dispatchJob: job } : {}),
      },
    };
  }

  if (!existing) {
    // The scheduler can publish SCHEDULED before submission is persisted.
    // Dispatch checks for a persisted job, and its QUEUED event advances the state.
    return {};
  }
  if (
    (value.dispatchId ?? id) !== (existing.dispatchId ?? id) ||
    (value.retryCount !== undefined && value.retryCount !== existing.retryCount)
  )
    return {};

  if (topic === KAFKA_TOPICS.JOB_STATE_CHANGE) {
    job = await updateJobStatus(client, id, value.newStatus as Job['status'], {
      workerId: value.workerId,
    });
    return job ? { job } : {};
  }

  if (['SUCCESS', 'DEAD', 'CANCELLED'].includes(existing.status)) return {};
  const errorMessage = String(value.errorMessage ?? 'Unknown error');
  const status =
    topic === KAFKA_TOPICS.JOB_COMPLETED
      ? 'SUCCESS'
      : existing.retryCount + 1 >= existing.maxRetries
        ? 'DEAD'
        : 'FAILED';
  if (existing.status === status && value.retryCount === undefined) return {};
  job = await updateJobStatus(client, id, status, { errorMessage }, value.retryCount !== undefined);
  if (!job || job.status !== status) return {};
  if (status === 'DEAD') {
    await addToDLQ(client, id, job.type, job.payload, errorMessage, job.retryCount);
  }
  const chain = status === 'SUCCESS' ? job.onSuccess : job.onFailure;
  if (chain) {
    const id = randomUUID();
    await client.query('INSERT INTO submission_outbox (id, job) VALUES ($1, $2)', [
      id,
      JSON.stringify({
        id,
        type: chain.nextJobType,
        payload: chain.payload,
        priority: chain.priority,
        status: 'PENDING',
        retryCount: 0,
        maxRetries: 3,
        correlationId: job.correlationId,
      }),
    ]);
  }
  return {
    job,
    event: {
      jobId: id,
      previousStatus: existing.status,
      newStatus: status,
      timestamp: job.updatedAt,
      correlationId: job.correlationId,
      ...(status !== 'SUCCESS' ? { errorMessage } : {}),
      ...(status === 'FAILED' ? { failedJob: job } : {}),
    },
  };
}

async function collectStateManagerMetrics(
  redis: ReturnType<typeof getRedisClient>,
  stateStore: RedisStateStore,
): Promise<string> {
  const types: Array<'email' | 'image' | 'data'> = ['email', 'image', 'data'];
  const metrics: Array<{
    name: string;
    help: string;
    type: 'counter' | 'gauge' | 'histogram';
    value: number;
    labels?: Record<string, string>;
  }> = [];

  for (const type of types) {
    const stats = await stateStore.getQueueStats(type);
    const labels = { queue: type };
    metrics.push(
      {
        name: 'taskqueue_queue_depth',
        help: 'Queue depth',
        type: 'gauge',
        value: stats.depth,
        labels,
      },
      {
        name: 'taskqueue_jobs_enqueued_total',
        help: 'Enqueued total',
        type: 'counter',
        value: stats.enqueueRate,
        labels,
      },
      {
        name: 'taskqueue_jobs_dequeued_total',
        help: 'Dequeued total',
        type: 'counter',
        value: stats.dequeueRate,
        labels,
      },
      {
        name: 'taskqueue_jobs_failed_total',
        help: 'Failed total',
        type: 'counter',
        value: stats.failed,
        labels,
      },
    );
  }

  const workers = await stateStore.getAllWorkers();
  metrics.push(
    {
      name: 'taskqueue_workers_active',
      help: 'Active workers',
      type: 'gauge',
      value: workers.length,
    },
    {
      name: 'taskqueue_state_manager_uptime_seconds',
      help: 'Uptime',
      type: 'gauge',
      value: process.uptime(),
    },
  );

  return formatMetrics(metrics);
}

// Self-invocation entrypoint
initTracing('state-manager', process.env.OTLP_ENDPOINT);
process.on('SIGTERM', () => {
  shutdownTracing().catch(() => {});
});

const DATABASE_URL =
  process.env.DATABASE_URL || 'postgresql://taskqueue:taskqueue@localhost:5432/taskqueue';
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || 'localhost:29092').split(',');
const REDIS_HOST = process.env.REDIS_HOST || 'localhost';
const REDIS_PORT = parseInt(process.env.REDIS_PORT || '6379', 10);
const METRICS_PORT = parseInt(process.env.METRICS_PORT || '3300', 10);

startStateManager({
  kafka: { brokers: KAFKA_BROKERS, clientId: 'state-manager' },
  redis: { host: REDIS_HOST, port: REDIS_PORT },
  databaseUrl: DATABASE_URL,
  metricsPort: METRICS_PORT,
});
