import { consoleRouter, localConsoleEnabled } from './console-router';
import jwt from 'jsonwebtoken';
import express from 'express';
import helmet from 'helmet';
import cors from 'cors';
import rateLimit from 'express-rate-limit';
import type { Producer } from 'kafkajs';
import { v4 as uuidv4, v5 as uuidv5 } from 'uuid';
import type { Pool } from 'pg';
import {
  imageOptions,
  csvOptions,
  csvInputKey,
  csvOutputKey,
  emailOptions,
  uploadKey,
  uploadTTL,
  outputKey,
  isRaster,
  createLogger,
  rowToJob,
  WorkerQueue,
  getProducer,
  getRedisClient,
  publishMessage,
  KAFKA_TOPICS,
  initTracing,
  shutdownTracing,
} from '@taskqueue/shared';
import type {
  KafkaConfig,
  RedisConfig,
  PendingJob,
  Job,
  JobType,
  JobPriority,
  QueueStats,
  DLQEntry,
} from '@taskqueue/shared';

const log = createLogger('api-gateway');

export interface APIGatewayConfig {
  port: number;
  kafka: KafkaConfig;
  redis: RedisConfig;
  jwtSecret: string;
  databaseUrl?: string;
}

/**
 * Main API Gateway service.
 * Exposes REST endpoints for job submission, status queries, and queue management.
 * Authenticates clients via JWT and rate-limits requests.
 */
export async function startAPIGateway(config: APIGatewayConfig): Promise<void> {
  const app = express();
  if (process.env.TRUST_PROXY_HOPS === '1') app.set('trust proxy', 1);
  // Express 4 does not forward rejected async handlers to error middleware.
  for (const method of ['get', 'post', 'delete'] as const) {
    const register = app[method].bind(app) as Function;
    (app as any)[method] = (path: string, ...handlers: express.RequestHandler[]) =>
      register(
        path,
        ...handlers.map(
          (handler) =>
            (req: express.Request, res: express.Response, next: express.NextFunction) => {
              Promise.resolve()
                .then(() => handler(req, res, next))
                .catch(next);
            },
        ),
      );
  }
  const producer = await getProducer(config.kafka);
  const redis = getRedisClient(config.redis);

  let pgPool: Pool | undefined;
  if (config.databaseUrl) {
    const { Pool } = await import('pg');
    pgPool = new Pool({ connectionString: config.databaseUrl, max: 5 });
  }

  app.use(helmet());
  app.use(cors());
  app.use(express.json({ limit: '1mb' }));

  const limiter = rateLimit({
    windowMs: 60_000,
    max: 100,
    standardHeaders: true,
    legacyHeaders: false,
    message: { error: 'Too many requests, please try again later' },
  });
  app.use(limiter);

  app.use((req, _res, next) => {
    log.info({ method: req.method, path: req.path }, 'Request');
    next();
  });

  const localConsole = localConsoleEnabled();
  app.use('/console', consoleRouter(config.jwtSecret, localConsole));

  const smtpEnabled = Boolean(process.env.TASKQUEUE_SMTP_URL && process.env.TASKQUEUE_SMTP_FROM);
  app.get('/console/capabilities', (_req, res) => {
    res.set('Cache-Control', 'no-store').json({
      email: smtpEnabled,
      localInbox: smtpEnabled && localConsole && process.env.TASKQUEUE_LOCAL_INBOX === '1',
    });
  });

  app.post(
    '/uploads/csv',
    authenticate(config.jwtSecret),
    express.raw({ type: 'text/csv', limit: '2mb', inflate: false }),
    async (req, res) => {
      if (!Buffer.isBuffer(req.body) || !req.body.length) {
        res.status(415).json({ error: 'Upload a nonempty UTF-8 CSV file' });
        return;
      }
      const uploadId = uuidv4();
      await redis.set(csvInputKey(uploadId), req.body, 'EX', uploadTTL);
      res.set('Cache-Control', 'no-store').status(201).json({ uploadId });
    },
  );

  app.post(
    '/uploads',
    authenticate(config.jwtSecret),
    express.raw({ type: ['image/png', 'image/jpeg', 'image/webp'], limit: '8mb', inflate: false }),
    async (req, res) => {
      if (!Buffer.isBuffer(req.body) || !isRaster(req.body)) {
        res.status(415).json({ error: 'Upload a PNG, JPEG or WebP image' });
        return;
      }
      const uploadId = uuidv4();
      await redis.set(uploadKey(uploadId), req.body, 'EX', uploadTTL);
      res.set('Cache-Control', 'no-store').status(201).json({ uploadId });
    },
  );

  /**
   * POST /jobs - Submit a new job
   */
  app.post('/jobs', authenticate(config.jwtSecret), async (req, res) => {
    try {
      const {
        type,
        priority = 3,
        payload = {},
        idempotencyKey,
        maxRetries = 3,
        scheduledAt,
        onSuccess,
        onFailure,
        webhookUrl,
      } = req.body;

      if (!type || !['email', 'image', 'data'].includes(type)) {
        res.status(400).json({ error: 'Invalid job type. Must be: email, image, or data' });
        return;
      }

      if (!Number.isInteger(priority) || priority < 1 || priority > 5) {
        res.status(400).json({ error: 'Priority must be an integer between 1 and 5' });
        return;
      }

      if (!Number.isInteger(maxRetries) || maxRetries < 0 || maxRetries > 100) {
        res.status(400).json({ error: 'maxRetries must be an integer between 0 and 100' });
        return;
      }

      if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) {
        res.status(400).json({ error: 'payload must be a JSON object' });
        return;
      }

      if (
        scheduledAt != null &&
        (typeof scheduledAt !== 'string' || isNaN(Date.parse(scheduledAt)))
      ) {
        res.status(400).json({ error: 'Invalid scheduledAt date' });
        return;
      }

      if (
        idempotencyKey != null &&
        (typeof idempotencyKey !== 'string' ||
          !idempotencyKey.trim() ||
          idempotencyKey.length > 255)
      ) {
        res
          .status(400)
          .json({ error: 'idempotencyKey must be a nonempty string up to 255 characters' });
        return;
      }

      for (const chain of [onSuccess, onFailure]) {
        if (
          chain != null &&
          (!['email', 'image', 'data'].includes(chain.nextJobType) ||
            !Number.isInteger(chain.priority) ||
            chain.priority < 1 ||
            chain.priority > 5 ||
            !chain.payload ||
            typeof chain.payload !== 'object' ||
            Array.isArray(chain.payload))
        ) {
          res.status(400).json({ error: 'Invalid chained job' });
          return;
        }
      }
      if (webhookUrl != null && (typeof webhookUrl !== 'string' || webhookUrl.length > 2048)) {
        res.status(400).json({ error: 'Invalid webhook URL' });
        return;
      }

      const imageUpload = type === 'image' && 'uploadId' in payload;
      const csvUpload = type === 'data' && payload.operation === 'clean-csv';
      if (type === 'email' && payload.delivery === 'smtp' && !smtpEnabled) {
        res
          .status(503)
          .json({ error: 'Email delivery is unavailable. Configure SMTP or run ./tq studio.' });
        return;
      }
      try {
        if (imageUpload) imageOptions(payload);
        if (csvUpload) csvOptions(payload);
        if (type === 'email' && payload.delivery === 'smtp') emailOptions(payload);
      } catch (error) {
        res.status(400).json({ error: (error as Error).message });
        return;
      }
      if (
        (imageUpload || csvUpload) &&
        scheduledAt &&
        Date.parse(scheduledAt) > Date.now() + (uploadTTL - 60) * 1000
      ) {
        res.status(400).json({ error: 'Schedule uploaded files within 59 minutes' });
        return;
      }

      const job: PendingJob = {
        id: uuidv4(),
        type: type as JobType,
        priority: priority as JobPriority,
        payload,
        idempotencyKey: idempotencyKey || null,
        maxRetries,
        scheduledAt: scheduledAt || null,
        onSuccess: onSuccess || null,
        onFailure: onFailure || null,
        webhookUrl: webhookUrl || null,
      };

      const submission = {
        ...job,
        status: 'PENDING',
        correlationId: uuidv4(),
        retryCount: 0,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      };
      if (!idempotencyKey) {
        await publishMessage(producer, KAFKA_TOPICS.JOB_SUBMITTED, job.id, submission);
        res.status(201).json({ job });
        return;
      }

      const key = `idempotency:${idempotencyKey}`;
      const durable = await pgPool?.query('SELECT * FROM jobs WHERE idempotency_key = $1', [
        idempotencyKey,
      ]);
      if (durable?.rows[0]) {
        res.status(200).json({ job: rowToJob(durable.rows[0]), deduplicated: true });
        return;
      }
      const won = await redis.set(key, JSON.stringify(submission), 'NX');
      const reserved = won ? submission : JSON.parse((await redis.get(key))!);
      // Legacy entries were written only after a successful Kafka publish.
      if (reserved.correlationId && !(await redis.exists(`idempotency:sent:${reserved.id}`))) {
        await publishMessage(producer, KAFKA_TOPICS.JOB_SUBMITTED, reserved.id, reserved);
        await redis.set(`idempotency:sent:${reserved.id}`, '1');
      }
      res.status(won ? 201 : 200).json({ job: reserved, ...(!won && { deduplicated: true }) });
    } catch (err) {
      log.error({ err }, 'Failed to submit job');
      res.status(500).json({ error: 'Failed to submit job' });
    }
  });

  /**
   * GET /jobs - List recent jobs with optional type and status filters.
   */
  app.get('/jobs', authenticate(config.jwtSecret), async (req, res) => {
    if (!pgPool) {
      res.status(501).json({ error: 'Job listing requires a database connection' });
      return;
    }

    const type = req.query.type as string | undefined;
    const status = req.query.status as string | undefined;
    const requestedLimit = Number(req.query.limit || 50);
    const limit = Number.isInteger(requestedLimit)
      ? Math.min(200, Math.max(1, requestedLimit))
      : 50;

    if (type && !['email', 'image', 'data'].includes(type)) {
      res.status(400).json({ error: 'Invalid job type' });
      return;
    }

    const validStatuses = [
      'PENDING',
      'QUEUED',
      'SCHEDULED',
      'RUNNING',
      'SUCCESS',
      'FAILED',
      'DEAD',
      'CANCELLED',
    ];
    if (status && !validStatuses.includes(status.toUpperCase())) {
      res.status(400).json({ error: 'Invalid job status' });
      return;
    }

    try {
      const conditions: string[] = [];
      const params: unknown[] = [];
      if (type) {
        params.push(type);
        conditions.push(`type = $${params.length}`);
      }
      if (status) {
        params.push(status.toUpperCase());
        conditions.push(`status = $${params.length}`);
      }
      params.push(limit);

      const result = await pgPool.query<Record<string, unknown>>(
        `SELECT * FROM jobs
         ${conditions.length ? `WHERE ${conditions.join(' AND ')}` : ''}
         ORDER BY created_at DESC
         LIMIT $${params.length}`,
        params,
      );
      res.json({ jobs: result.rows, count: result.rows.length });
    } catch (err) {
      log.error({ err }, 'Failed to list jobs');
      res.status(500).json({ error: 'Failed to list jobs' });
    }
  });

  /**
   * GET /jobs/:id - Get job status
   */
  async function findJob(id: string): Promise<Job | null> {
    if (!/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id)) return null;
    const [cached, cancelled] = await redis.mget(`job:state:${id}`, `job:cancelled:${id}`);
    if (cached) {
      const job: Job = JSON.parse(cached);
      return cancelled ? { ...job, status: 'CANCELLED' } : job;
    }
    const result = await pgPool?.query('SELECT * FROM jobs WHERE id = $1', [id]);
    return result?.rows[0] ? rowToJob(result.rows[0]) : null;
  }

  app.get('/jobs/:id/download', authenticate(config.jwtSecret), async (req, res) => {
    const job = await findJob(req.params.id as string);
    const csv = job?.type === 'data' && job.payload.operation === 'clean-csv';
    const image = job?.type === 'image' && job.payload.uploadId;
    if (!job || (!csv && !image) || job.status !== 'SUCCESS') {
      res.status(404).json({ error: 'No completed file for this job' });
      return;
    }
    const output = await redis.getBuffer(csv ? csvOutputKey(job.id) : outputKey(job.id));
    if (!output) {
      res.status(410).json({ error: 'File expired. Submit the original file again.' });
      return;
    }
    const format = csv ? 'zip' : imageOptions(job.payload).format;
    res
      .set('Cache-Control', 'private, no-store')
      .attachment(`taskqueue-${job.id}.${format}`)
      .send(output);
  });

  app.get('/jobs/:id', authenticate(config.jwtSecret), async (req, res) => {
    const job = await findJob(req.params.id as string);
    if (!job) {
      res.status(404).json({ error: 'Job not found' });
      return;
    }
    const {
      id,
      type,
      status,
      priority,
      retryCount,
      maxRetries,
      scheduledAt,
      startedAt,
      completedAt,
      failedAt,
      createdAt,
      updatedAt,
    } = job;
    res.json({
      job: {
        id,
        type,
        status,
        priority,
        retryCount,
        maxRetries,
        scheduledAt,
        startedAt,
        completedAt,
        ...((job.type === 'image' && job.payload.uploadId) ||
        (job.type === 'data' && job.payload.operation === 'clean-csv')
          ? { payload: job.payload }
          : {}),
        ...(job.errorMessage ? { errorMessage: job.errorMessage } : {}),
        failedAt,
        createdAt,
        updatedAt,
      },
    });
  });

  app.post('/jobs/:id/watch-ticket', authenticate(config.jwtSecret), async (req, res) => {
    const job = await findJob(req.params.id as string);
    if (!job) {
      res.status(404).json({ error: 'Job not found' });
      return;
    }
    const ticket = uuidv4();
    await redis.set(`watch:ticket:${ticket}`, job.id, 'EX', 30);
    res.json({ ticket });
  });

  /**
   * POST /jobs/:id/cancel - Cancel a job
   */
  app.post('/jobs/:id/cancel', authenticate(config.jwtSecret), async (req, res) => {
    const jobId = req.params['id'] as string;
    const initial = await findJob(jobId);
    if (!initial) {
      res.status(404).json({ error: 'Job not found' });
      return;
    }
    const queue = new WorkerQueue(redis, initial.type);
    const owner = uuidv4();
    if (!(await queue.acquireLock(jobId, owner, 60))) {
      res.status(409).json({ error: 'Job execution has already started' });
      return;
    }
    try {
      const job = await findJob(jobId);
      if (!job || !['PENDING', 'SCHEDULED', 'QUEUED'].includes(job.status)) {
        res
          .status(409)
          .json({ error: `Job in ${job?.status ?? 'unknown'} state cannot be cancelled` });
        return;
      }
      await publishMessage(producer, KAFKA_TOPICS.JOB_STATE_CHANGE, jobId, {
        jobId,
        previousStatus: job.status,
        newStatus: 'CANCELLED',
        dispatchId: job.dispatchId,
        timestamp: new Date().toISOString(),
        correlationId: job.correlationId,
      });
      await redis.set(`job:cancelled:${jobId}`, '1', 'EX', 86400);
      res.json({ jobId, status: 'CANCELLED' });
    } finally {
      await queue.releaseLock(jobId, owner);
    }
  });

  /**
   * POST /jobs/:id/retry - Retry a failed job
   */
  app.post('/jobs/:id/retry', authenticate(config.jwtSecret), async (req, res) => {
    const jobId = req.params['id'] as string;
    const job = await findJob(jobId);
    if (!job) {
      res.status(404).json({ error: 'Job not found' });
      return;
    }

    if (job.status !== 'FAILED' && job.status !== 'DEAD') {
      res.status(400).json({ error: 'Only failed or dead jobs can be retried' });
      return;
    }

    await publishMessage(producer, KAFKA_TOPICS.JOB_SUBMITTED, jobId, {
      ...job,
      status: 'PENDING',
      dispatchId: uuidv5(`${job.dispatchId ?? job.id}:manual:${job.retryCount}`, uuidv5.URL),
      previousDispatchId: job.dispatchId ?? job.id,
      scheduledAt: null,
      retryCount: 0,
    });

    res.json({ jobId, status: 'PENDING' });
  });

  /**
   * GET /queues/stats - Get queue statistics
   */
  app.get('/queues/stats', async (_req, res) => {
    const types: JobType[] = ['email', 'image', 'data'];
    const stats: QueueStats[] = [];

    for (const type of types) {
      const [enqueued, depth, failed] = await Promise.all([
        redis.get(`metrics:${type}:enqueued`),
        redis.llen(`queue:${type}`),
        redis.get(`metrics:${type}:failed`),
      ]);

      stats.push({
        queueName: type,
        depth: depth || 0,
        processing: 0,
        failed: parseInt((failed as string) || '0', 10),
        enqueueRate: parseInt((enqueued as string) || '0', 10),
        dequeueRate: 0,
      });
    }

    res.json({ queues: stats });
  });

  /**
   * GET /dlq - List Dead Letter Queue entries
   */
  app.get('/dlq', authenticate(config.jwtSecret), async (req, res) => {
    if (!pgPool) {
      res.status(501).json({ error: 'DLQ management requires a database connection' });
      return;
    }

    try {
      const jobType = req.query.type as string | undefined;
      let query = 'SELECT * FROM dlq WHERE requeued = FALSE';
      const params: unknown[] = [];

      if (jobType && ['email', 'image', 'data'].includes(jobType)) {
        query += ' AND job_type = $1';
        params.push(jobType);
      }
      query += ' ORDER BY failed_at DESC LIMIT 100';

      const result = await pgPool.query<Record<string, unknown>>(query, params);
      res.json({ entries: result.rows, count: result.rows.length });
    } catch (err) {
      log.error({ err }, 'Failed to list DLQ');
      res.status(500).json({ error: 'Failed to list DLQ' });
    }
  });

  /**
   * POST /dlq/:id/requeue - Requeue a DLQ entry
   */
  app.post('/dlq/:id/requeue', authenticate(config.jwtSecret), async (req, res) => {
    if (!pgPool) {
      res.status(501).json({ error: 'DLQ management requires a database connection' });
      return;
    }

    try {
      const entryId = req.params['id'] as string;

      const id = uuidv4();
      const result = await pgPool.query(
        `WITH claimed AS (
           UPDATE dlq SET requeued = TRUE WHERE id = $1 AND NOT requeued
           RETURNING job_type, payload
         )
         INSERT INTO submission_outbox (id, job)
         SELECT $2, jsonb_build_object(
           'id', $2::uuid, 'type', job_type, 'payload', payload, 'priority', 3,
           'maxRetries', 3, 'retryCount', 0, 'status', 'PENDING',
           'correlationId', $3::uuid, 'createdAt', now(), 'updatedAt', now()
         ) FROM claimed`,
        [entryId, id, uuidv4()],
      );
      if (!result.rowCount) {
        res.status(404).json({ error: 'DLQ entry not found or already requeued' });
        return;
      }
      res.json({ requeued: true, newJobId: id });
    } catch (err) {
      log.error({ err }, 'Failed to requeue DLQ entry');
      res.status(500).json({ error: 'Failed to requeue' });
    }
  });

  /**
   * GET /cron - List cron jobs
   */
  app.get('/cron', authenticate(config.jwtSecret), async (_req, res) => {
    if (!pgPool) {
      res.status(501).json({ error: 'Cron management requires a database connection' });
      return;
    }

    try {
      const result = await pgPool.query('SELECT * FROM cron_jobs ORDER BY next_run ASC');
      res.json({ cronJobs: result.rows, count: result.rows.length });
    } catch (err) {
      log.error({ err }, 'Failed to list cron jobs');
      res.status(500).json({ error: 'Failed to list cron jobs' });
    }
  });

  /**
   * POST /cron - Create a cron job
   */
  app.post('/cron', authenticate(config.jwtSecret), async (req, res) => {
    if (!pgPool) {
      res.status(501).json({ error: 'Cron management requires a database connection' });
      return;
    }

    try {
      const { name, cronExpression, jobType, payload = {}, priority = 3 } = req.body;

      if (!name || !cronExpression || !jobType) {
        res.status(400).json({ error: 'name, cronExpression, and jobType are required' });
        return;
      }

      if (!['email', 'image', 'data'].includes(jobType)) {
        res.status(400).json({ error: 'Invalid jobType' });
        return;
      }

      if (
        typeof name !== 'string' ||
        name.length > 255 ||
        typeof cronExpression !== 'string' ||
        !Number.isInteger(priority) ||
        priority < 1 ||
        priority > 5 ||
        !payload ||
        typeof payload !== 'object' ||
        Array.isArray(payload)
      ) {
        res.status(400).json({
          error: 'Provide a valid name, cron expression, object payload, and priority 1–5',
        });
        return;
      }
      const { CronExpressionParser } = await import('cron-parser');
      let interval;
      try {
        interval = CronExpressionParser.parse(cronExpression);
      } catch {
        res.status(400).json({ error: 'Invalid cron expression' });
        return;
      }
      const nextRun = interval.next().toDate();

      const result = await pgPool.query(
        `INSERT INTO cron_jobs (name, cron_expression, job_type, payload, priority, next_run)
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING *`,
        [name, cronExpression, jobType, JSON.stringify(payload), priority, nextRun],
      );

      res.status(201).json({ cronJob: result.rows[0] });
    } catch (err) {
      log.error({ err }, 'Failed to create cron job');
      res.status(500).json({ error: 'Failed to create cron job' });
    }
  });

  /**
   * DELETE /cron/:id - Delete a cron job
   */
  app.delete('/cron/:id', authenticate(config.jwtSecret), async (req, res) => {
    if (!pgPool) {
      res.status(501).json({ error: 'Cron management requires a database connection' });
      return;
    }

    try {
      const id = req.params['id'] as string;
      const result = await pgPool.query(
        'UPDATE cron_jobs SET enabled = FALSE, updated_at = NOW() WHERE id = $1 RETURNING *',
        [id],
      );

      if (result.rows.length === 0) {
        res.status(404).json({ error: 'Cron job not found' });
        return;
      }

      res.json({ disabled: true, id });
    } catch (err) {
      log.error({ err }, 'Failed to delete cron job');
      res.status(500).json({ error: 'Failed to delete cron job' });
    }
  });

  /**
   * GET /health - Health check
   */
  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'api-gateway', uptime: process.uptime() });
  });

  app.use((err: any, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
    log.error({ err }, 'Request failed');
    const status = err.status === 400 ? 400 : err.status === 413 ? 413 : 503;
    res.status(status).json({
      error:
        status === 400
          ? 'Invalid JSON request'
          : status === 413
            ? 'Request too large'
            : 'Service temporarily unavailable; try again',
    });
  });

  const onListening = () => log.info({ port: config.port }, 'API Gateway listening');
  if (localConsole) app.listen(config.port, '127.0.0.1', onListening);
  else app.listen(config.port, onListening);
}

function authenticate(secret: string): express.RequestHandler {
  return (req, res, next) => {
    const authHeader = req.headers.authorization;
    if (!authHeader) {
      res.status(401).json({ error: 'Missing authorization header' });
      return;
    }

    const token = authHeader.replace('Bearer ', '');
    try {
      jwt.verify(token, secret);
      next();
    } catch {
      res.status(401).json({ error: 'Invalid or expired token' });
    }
  };
}

// Self-invocation entrypoint
initTracing('api-gateway', process.env.OTLP_ENDPOINT);
process.on('SIGTERM', () => {
  shutdownTracing().catch(() => {});
});

const PORT = parseInt(process.env.PORT || '3000', 10);
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || 'localhost:29092').split(',');
const REDIS_HOST = process.env.REDIS_HOST || 'localhost';
const REDIS_PORT = parseInt(process.env.REDIS_PORT || '6379', 10);
const JWT_SECRET = process.env.JWT_SECRET || '';
if (JWT_SECRET.length < 32) throw new Error('JWT_SECRET must contain at least 32 characters');

startAPIGateway({
  port: PORT,
  kafka: { brokers: KAFKA_BROKERS, clientId: 'api-gateway' },
  redis: { host: REDIS_HOST, port: REDIS_PORT },
  jwtSecret: JWT_SECRET,
  databaseUrl: process.env.DATABASE_URL,
});
