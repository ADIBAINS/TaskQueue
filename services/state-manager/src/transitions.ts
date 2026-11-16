import type { JobStatus } from '@taskqueue/shared';

/** Ignore duplicate and late delivery without reopening a terminal job. */
export function canTransition(current: JobStatus, next: JobStatus): boolean {
  if (current === next || ['SUCCESS', 'DEAD', 'CANCELLED'].includes(current)) return false;
  if (current === 'RUNNING' && ['PENDING', 'SCHEDULED', 'QUEUED'].includes(next)) return false;
  if (current === 'QUEUED' && ['PENDING', 'SCHEDULED'].includes(next)) return false;
  if (current === 'SCHEDULED' && next === 'PENDING') return false;
  // FAILED is retryable; explicit manual retry uses resetJobForRetry instead.
  return true;
}
