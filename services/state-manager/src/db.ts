import { canTransition } from './transitions.js';
import { Pool, type PoolClient } from 'pg';
import { createLogger, rowToJob } from '@taskqueue/shared';
import type { Job, JobStatus, DLQEntry, CronJob } from '@taskqueue/shared';

const log = createLogger('state-manager:db');

let pool: Pool;

/**
 * Initialize the PostgreSQL connection pool.
 */
export function initDB(connectionString: string): void {
  pool = new Pool({
    connectionString,
    max: 20,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 5000,
  });

  pool.on('error', (err) => {
    log.error({ err }, 'Unexpected PostgreSQL pool error');
  });
}

/**
 * Get the database connection pool.
 */
export function getPool(): Pool {
  if (!pool) {
    throw new Error('Database pool not initialized. Call initDB() first.');
  }
  return pool;
}

/**
 * Create a new job in the PENDING state.
 */
export async function createJob(
  client: PoolClient,
  job: Omit<Job, 'createdAt' | 'updatedAt'>,
): Promise<Job> {
  const result = await client.query<Job>(
    `INSERT INTO jobs (id, type, priority, status, payload, idempotency_key, correlation_id,
        retry_count, max_retries, scheduled_at, on_success, on_failure, webhook_url)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
       RETURNING *`,
    [
      job.id,
      job.type,
      job.priority,
      job.status,
      JSON.stringify(job.payload),
      job.idempotencyKey ?? null,
      job.correlationId,
      job.retryCount,
      job.maxRetries,
      job.scheduledAt ?? null,
      job.onSuccess ? JSON.stringify(job.onSuccess) : null,
      job.onFailure ? JSON.stringify(job.onFailure) : null,
      job.webhookUrl ?? null,
    ],
  );
  return rowToJob(result.rows[0]! as unknown as Record<string, unknown>);
}

/**
 * Update a job's status and return the updated job.
 */
export async function updateJobStatus(
  client: PoolClient,
  jobId: string,
  status: JobStatus,
  metadata: Record<string, unknown> = {},
  confirmedAttempt = false,
): Promise<Job | null> {
  const existing = await client.query<Record<string, unknown>>(
    'SELECT * FROM jobs WHERE id = $1 FOR UPDATE',
    [jobId],
  );
  if (existing.rows.length === 0) {
    return null;
  }

  const previousStatus = existing.rows[0]!.status as JobStatus;
  if (
    !canTransition(previousStatus, status) &&
    !(confirmedAttempt && previousStatus === 'FAILED' && status === 'FAILED')
  ) {
    return rowToJob(existing.rows[0]!);
  }
  const updates: string[] = ['status = $2', 'updated_at = NOW()'];
  const values: unknown[] = [jobId, status];
  let paramIndex = 3;

  if (status === 'RUNNING') {
    updates.push('started_at = NOW()');
    if (metadata.workerId) {
      updates.push(`worker_id = $${paramIndex++}`);
      values.push(metadata.workerId);
    }
  } else if (status === 'SUCCESS') {
    updates.push('completed_at = NOW()');
  } else if (status === 'FAILED' || status === 'DEAD') {
    updates.push('failed_at = NOW()');
    updates.push(`retry_count = retry_count + 1`);
    if (metadata.errorMessage) {
      updates.push(`error_message = $${paramIndex++}`);
      values.push(metadata.errorMessage);
    }
  }

  const result = await client.query<Record<string, unknown>>(
    `UPDATE jobs SET ${updates.join(', ')} WHERE id = $1 RETURNING *`,
    values,
  );

  if (result.rows.length === 0) {
    return null;
  }

  const job = rowToJob(result.rows[0]!);

  await client.query(
    `INSERT INTO audit_log (job_id, previous_status, new_status, metadata, correlation_id)
       VALUES ($1, $2, $3, $4, $5)`,
    [jobId, previousStatus, status, JSON.stringify(metadata), job.correlationId],
  );

  return job;
}

/**
 * Reset an existing failed job for a user-requested retry.
 */
export async function resetJobForRetry(
  client: PoolClient,
  jobId: string,
  dispatchId: string,
): Promise<Job | null> {
  const existing = await client.query<Record<string, unknown>>(
    'SELECT * FROM jobs WHERE id = $1 FOR UPDATE',
    [jobId],
  );
  if (existing.rows.length === 0) {
    return null;
  }

  const previous = rowToJob(existing.rows[0]!);
  if (previous.status !== 'FAILED' && previous.status !== 'DEAD') {
    return previous;
  }

  const result = await client.query<Record<string, unknown>>(
    `UPDATE jobs
       SET status = 'PENDING', retry_count = 0, started_at = NULL,
           completed_at = NULL, failed_at = NULL, error_message = NULL,
           worker_id = NULL, dispatch_id = $2, updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
    [jobId, dispatchId],
  );
  const job = rowToJob(result.rows[0]!);

  await client.query(
    `INSERT INTO audit_log (job_id, previous_status, new_status, metadata, correlation_id)
       VALUES ($1, $2, 'PENDING', $3, $4)`,
    [jobId, previous.status, JSON.stringify({ reason: 'manual_retry' }), job.correlationId],
  );

  return job;
}

/**
 * Get a job by ID.
 */
export async function getJob(jobId: string, client: PoolClient): Promise<Job | null> {
  const result = await client.query<Record<string, unknown>>(
    'SELECT * FROM jobs WHERE id = $1 FOR UPDATE',
    [jobId],
  );
  if (result.rows.length === 0) return null;
  return rowToJob(result.rows[0]!);
}

/**
 * Find a job by idempotency key.
 */
export async function getJobByIdempotencyKey(key: string): Promise<Job | null> {
  const result = await pool.query<Record<string, unknown>>(
    'SELECT * FROM jobs WHERE idempotency_key = $1',
    [key],
  );
  if (result.rows.length === 0) return null;
  return rowToJob(result.rows[0]!);
}

/**
 * Add an entry to the Dead Letter Queue.
 */
export async function addToDLQ(
  client: PoolClient,
  jobId: string,
  jobType: string,
  payload: Record<string, unknown>,
  errorMessage: string,
  retryCount: number,
): Promise<DLQEntry> {
  const result = await client.query<DLQEntry>(
    `INSERT INTO dlq (job_id, job_type, payload, error_message, retry_count)
     VALUES ($1, $2, $3, $4, $5)
     RETURNING *`,
    [jobId, jobType, JSON.stringify(payload), errorMessage, retryCount],
  );
  return result.rows[0]!;
}

/**
 * Get all DLQ entries, optionally filtered by job type.
 */
export async function getDLQEntries(jobType?: string): Promise<DLQEntry[]> {
  let query = 'SELECT * FROM dlq WHERE requeued = FALSE';
  const params: unknown[] = [];
  if (jobType) {
    query += ' AND job_type = $1';
    params.push(jobType);
  }
  query += ' ORDER BY failed_at DESC';
  const result = await pool.query<DLQEntry>(query, params);
  return result.rows;
}

/**
 * Mark a DLQ entry as requeued.
 */
export async function requeueDLQEntry(id: string): Promise<void> {
  await pool.query('UPDATE dlq SET requeued = TRUE WHERE id = $1', [id]);
}

/**
 * Get all registered cron jobs.
 */
export async function getCronJobs(): Promise<CronJob[]> {
  const result = await pool.query<CronJob>(
    'SELECT * FROM cron_jobs WHERE enabled = TRUE ORDER BY next_run ASC',
  );
  return result.rows;
}

/**
 * Update a cron job's last_run and next_run timestamps.
 */
export async function updateCronJobRun(id: string, nextRun: string): Promise<void> {
  await pool.query(
    'UPDATE cron_jobs SET last_run = NOW(), next_run = $1, updated_at = NOW() WHERE id = $2',
    [nextRun, id],
  );
}
