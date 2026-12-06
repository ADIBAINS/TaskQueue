import type { Job, JobStatus } from './index.js';

export function rowToJob(row: Record<string, unknown>): Job {
  return {
    id: row.id as string,
    ...(row.dispatch_id ? { dispatchId: row.dispatch_id as string } : {}),
    type: row.type as Job['type'],
    priority: row.priority as Job['priority'],
    status: row.status as JobStatus,
    payload: (row.payload as Record<string, unknown>) || {},
    idempotencyKey: (row.idempotency_key as string) || null,
    correlationId: row.correlation_id as string,
    retryCount: (row.retry_count as number) || 0,
    maxRetries: (row.max_retries as number) ?? 3,
    scheduledAt: (row.scheduled_at as string) || null,
    startedAt: (row.started_at as string) || null,
    completedAt: (row.completed_at as string) || null,
    failedAt: (row.failed_at as string) || null,
    errorMessage: (row.error_message as string) || null,
    workerId: (row.worker_id as string) || null,
    onSuccess: (row.on_success as Job['onSuccess']) || null,
    onFailure: (row.on_failure as Job['onFailure']) || null,
    webhookUrl: (row.webhook_url as string) || null,
    createdAt: row.created_at as string,
    updatedAt: row.updated_at as string,
  };
}
