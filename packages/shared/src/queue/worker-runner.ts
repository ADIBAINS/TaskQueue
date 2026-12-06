import { setTimeout as delay } from 'node:timers/promises';
import { v4 as uuidv4 } from 'uuid';
import { createLogger } from '../logger/index.js';
import { getProducer, publishMessage, KAFKA_TOPICS } from '../kafka/index.js';
import type { KafkaConfig } from '../kafka/index.js';
import { getRedisClient, heartbeat } from '../redis/index.js';
import type { RedisConfig } from '../redis/index.js';
import { WorkerQueue } from './worker-queue.js';
import type { Job, JobType } from '../types/index.js';
import type { Producer } from 'kafkajs';
import { createMetricsServer, formatMetrics } from '../metrics-server.js';
import { initTracing, shutdownTracing } from '../tracing.js';
import type { Redis } from 'ioredis';

const log = createLogger('worker');

/**
 * Configuration for a worker pool instance.
 */
export interface WorkerConfig {
  workerType: JobType;
  kafka: KafkaConfig;
  redis: RedisConfig;
  maxConcurrency: number;
  metricsPort: number;
}

/**
 * A semaphore implementation using a counter to control concurrent job execution.
 * Used to limit the number of jobs a worker processes simultaneously.
 */
export class Semaphore {
  private count: number;
  private readonly queue: Array<() => void> = [];

  constructor(max: number) {
    this.count = max;
  }

  /**
   * Acquire a permit. Blocks if no permits are available.
   */
  async acquire(): Promise<void> {
    if (this.count > 0) {
      this.count--;
      return;
    }
    return new Promise<void>((resolve) => {
      this.queue.push(resolve);
    });
  }

  /**
   * Release a permit, potentially unblocking a waiting acquirer.
   */
  release(): void {
    const next = this.queue.shift();
    if (next) {
      next();
    } else {
      this.count++;
    }
  }

  /**
   * Return the number of available permits.
   */
  available(): number {
    return this.count;
  }
}

/**
 * Heartbeat loop that signals the worker is alive every 5 seconds.
 */
function startHeartbeat(
  redis: ReturnType<typeof getRedisClient>,
  workerId: string,
): NodeJS.Timeout {
  return setInterval(async () => {
    try {
      await heartbeat(redis, workerId, 15);
    } catch {
      // heartbeat failure is non-fatal
    }
  }, 5000);
}

/**
 * Execute a claimed job and publish the outcome before acknowledging its lease.
 */
async function processJob(
  job: Job,
  workerId: string,
  producer: Producer,
  redis: ReturnType<typeof getRedisClient>,
  workerType: JobType,
  execute: (
    job: Job,
  ) => Promise<{ success: boolean; result?: Record<string, unknown>; error?: string }>,
  renew: () => Promise<boolean>,
): Promise<void> {
  const startTime = Date.now();
  const [cached, cancelled] = await redis.mget(`job:state:${job.id}`, `job:cancelled:${job.id}`);
  if (cancelled) return;
  const state: Job | null = cached ? JSON.parse(cached) : null;
  if (
    state &&
    (['CANCELLED', 'SUCCESS', 'DEAD'].includes(state.status) ||
      (job.dispatchId ?? job.id) !== (state.dispatchId ?? state.id) ||
      (job.retryCount ?? 0) < state.retryCount)
  )
    return;

  const attempt = {
    jobId: job.id,
    workerType,
    workerId,
    correlationId: job.correlationId,
    dispatchId: job.dispatchId,
    retryCount: job.retryCount ?? 0,
  };
  await publishMessage(producer, KAFKA_TOPICS.JOB_STATE_CHANGE, job.id, {
    ...attempt,
    previousStatus: 'QUEUED',
    newStatus: 'RUNNING',
    timestamp: new Date().toISOString(),
  });

  let result: Awaited<ReturnType<typeof execute>>;
  try {
    result = await execute(job);
  } catch (err) {
    result = { success: false, error: err instanceof Error ? err.message : 'Unknown error' };
  }
  if (!(await renew())) throw new Error('Job processing lease expired');

  const duration = Date.now() - startTime;
  await publishMessage(
    producer,
    result.success ? KAFKA_TOPICS.JOB_COMPLETED : KAFKA_TOPICS.JOB_FAILED,
    job.id,
    {
      ...attempt,
      duration,
      result: result.result,
      errorMessage: result.error,
      metadata: { workerId, duration },
    },
  );
  redis
    .set(`metrics:${workerType}:job_duration:${job.id}`, duration.toString(), 'EX', 3600)
    .catch((err) => log.warn({ err }, 'Metrics write failed'));
  if (!result.success) {
    redis
      .incr(`metrics:${workerType}:failed`)
      .catch((err) => log.warn({ err }, 'Metrics write failed'));
  }
}

/**
 * Recover expired leases and processing markers from older workers.
 */
async function reclaimOrphans(
  redis: ReturnType<typeof getRedisClient>,
  workerType: JobType,
): Promise<void> {
  const queue = new WorkerQueue(redis, workerType);
  await queue.recover();
  const expired = await queue.findExpiredLocks();

  if (expired.length > 0) {
    log.warn({ count: expired.length, workerType }, 'Reclaiming orphaned jobs');

    for (const jobId of expired) {
      const cached = await redis.get(`job:state:${jobId}`);
      if (cached) {
        const job: Job = JSON.parse(cached);
        if (job.type !== workerType) continue;
        await redis.eval(
          `
          if redis.call('EXISTS', KEYS[1]) == 1 and redis.call('EXISTS', KEYS[2]) == 0 then
            if ARGV[1] ~= '' then redis.call('RPUSH', KEYS[3], ARGV[1]) end
            redis.call('DEL', KEYS[1])
          end
          `,
          3,
          `processing:job:${jobId}`,
          `lock:job:${jobId}`,
          `queue:${workerType}`,
          ['SUCCESS', 'DEAD', 'CANCELLED'].includes(job.status) ? '' : cached,
        );
      }
    }
  }
}

/**
 * Start a worker pool for a specific job type.
 *
 * Workers pull jobs from a Redis-backed FIFO queue, process them with controlled
 * concurrency via a semaphore, renew active leases, and reclaim expired ones.
 *
 * @param config - Worker configuration including type, concurrency, and infra connections
 * @param execute - The job execution function, specific to the worker type
 */
export async function startWorker(
  config: WorkerConfig,
  execute: (
    job: Job,
  ) => Promise<{ success: boolean; result?: Record<string, unknown>; error?: string }>,
): Promise<void> {
  const redis = getRedisClient(config.redis);
  const producer = await getProducer(config.kafka);
  const queue = new WorkerQueue(redis, config.workerType);
  const semaphore = new Semaphore(config.maxConcurrency);
  const workerId = `${config.workerType}-worker-${uuidv4().slice(0, 8)}`;

  initTracing(`${config.workerType}-worker`, process.env.OTLP_ENDPOINT);
  process.on('SIGTERM', () => {
    shutdownTracing().catch(() => {});
  });

  const metricsServer = createMetricsServer(
    config.metricsPort,
    `${config.workerType}-worker`,
    async () => collectWorkerMetrics(redis, config.workerType, workerId),
  );
  log.info({ workerId, metricsPort: config.metricsPort }, 'Worker metrics server started');

  log.info(
    { workerId, type: config.workerType, maxConcurrency: config.maxConcurrency },
    'Worker started',
  );

  const heartbeatTimer = startHeartbeat(redis, workerId);

  const reclaimer = setInterval(() => {
    reclaimOrphans(redis, config.workerType).catch((err) => {
      log.error({ err }, 'Reclaimer error');
    });
  }, 10_000);

  let stopping = false;
  async function workLoop(): Promise<void> {
    while (!stopping) {
      await semaphore.acquire();
      if (stopping) {
        semaphore.release();
        break;
      }
      try {
        const claimed = await queue.claim();
        if (!claimed) {
          semaphore.release();
          await delay(100);
          continue;
        }
        const { job, receipt } = claimed;
        const run = async () => {
          const owner = receipt.slice(0, 36);
          if (!(await queue.acquireLock(job.id, owner, 60))) {
            throw new Error('Job is locked; claim will be recovered');
          }
          const renew = async () =>
            (await queue.renew(receipt)) && (await queue.extendLock(job.id, owner, 60));
          const lockExtender = setInterval(() => {
            renew().catch((err) => log.error({ err, jobId: job.id }, 'Lease renewal failed'));
          }, 15000);
          try {
            redis
              .incr(`metrics:${config.workerType}:dequeued`)
              .catch((err) => log.warn({ err }, 'Metrics write failed'));
            await processJob(job, workerId, producer, redis, config.workerType, execute, renew);
            await queue.acknowledge(receipt);
          } finally {
            clearInterval(lockExtender);
            await queue.releaseLock(job.id, owner);
          }
        };
        run()
          .catch((err) => log.error({ err, jobId: job.id }, 'Job left for lease recovery'))
          .finally(() => semaphore.release());
      } catch (err) {
        semaphore.release();
        log.error({ err }, 'Worker claim failed');
        await delay(1000);
      }
    }
  }

  workLoop().catch((err) => log.error({ err }, 'Worker loop crashed'));

  process.on('SIGTERM', async () => {
    log.info({ workerId }, 'Worker shutting down...');
    clearInterval(heartbeatTimer);
    clearInterval(reclaimer);
    metricsServer.close();
    stopping = true;
  });
}

async function collectWorkerMetrics(
  redis: Redis,
  workerType: string,
  workerId: string,
): Promise<string> {
  const [depth, enqueued, dequeued, failed, heartbeatKeys] = await Promise.all([
    redis.llen(`queue:${workerType}`),
    redis.get(`metrics:${workerType}:enqueued`),
    redis.get(`metrics:${workerType}:dequeued`),
    redis.get(`metrics:${workerType}:failed`),
    redis.keys('heartbeat:*'),
  ]);

  return formatMetrics([
    {
      name: 'taskqueue_queue_depth',
      help: 'Current worker queue depth',
      type: 'gauge',
      value: depth || 0,
      labels: { queue: workerType, worker_id: workerId },
    },
    {
      name: 'taskqueue_jobs_enqueued_total',
      help: 'Total enqueued in worker queue',
      type: 'counter',
      value: parseInt((enqueued as string) || '0', 10),
      labels: { queue: workerType },
    },
    {
      name: 'taskqueue_jobs_dequeued_total',
      help: 'Total dequeued from worker queue',
      type: 'counter',
      value: parseInt((dequeued as string) || '0', 10),
      labels: { queue: workerType },
    },
    {
      name: 'taskqueue_jobs_failed_total',
      help: 'Total failed jobs',
      type: 'counter',
      value: parseInt((failed as string) || '0', 10),
      labels: { queue: workerType },
    },
    {
      name: 'taskqueue_workers_active',
      help: 'Active workers (heartbeat keys)',
      type: 'gauge',
      value: heartbeatKeys.length,
    },
    {
      name: 'taskqueue_worker_uptime_seconds',
      help: 'Worker process uptime',
      type: 'gauge',
      value: process.uptime(),
      labels: { worker_id: workerId },
    },
  ]);
}
