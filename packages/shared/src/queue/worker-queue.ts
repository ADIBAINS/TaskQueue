import { randomUUID } from 'node:crypto';
import type { Redis } from 'ioredis';
import type { Job, JobType } from '../types/index.js';

/**
 * A Redis-backed FIFO queue for worker pools.
 * Each worker type gets its own queue (e.g., `queue:email`, `queue:image`).
 * Uses Redis LIST operations (RPUSH for enqueue, BLPOP for blocking dequeue).
 */
export class WorkerQueue {
  private readonly key: string;
  private readonly lockPrefix: string;

  constructor(
    private readonly redis: Redis,
    workerType: JobType,
  ) {
    this.key = `queue:${workerType}`;
    this.lockPrefix = `lock:job:`;
  }

  /**
   * Push a job onto the tail of the FIFO queue.
   */
  async enqueue(job: Job): Promise<void> {
    await this.redis.rpush(this.key, JSON.stringify(job));
  }

  /**
   * Block until a job is available, then pop and return it from the head of the queue.
   * Blocks for up to `timeout` seconds (0 = block indefinitely).
   * Returns null if timeout is reached without a job.
   */
  async dequeue(timeout: number = 0): Promise<Job | null> {
    const result = await this.redis.blpop(this.key, timeout);
    if (!result || result.length < 2) {
      return null;
    }
    return JSON.parse(result[1]!) as Job;
  }

  private get processingKey(): string {
    return `processing:${this.key}`;
  }

  async claim(): Promise<{ receipt: string; job: Job } | null> {
    const receipt = (await this.redis.eval(
      `
      local raw = redis.call('LINDEX', KEYS[1], 0)
      if not raw then return false end
      local receipt = ARGV[1] .. raw
      local now = redis.call('TIME')
      redis.call('ZADD', KEYS[2], now[1] + 60, receipt)
      redis.call('LPOP', KEYS[1])
      return receipt
      `,
      2,
      this.key,
      this.processingKey,
      randomUUID(),
    )) as string | null;
    return receipt ? { receipt, job: JSON.parse(receipt.slice(36)) } : null;
  }

  async renew(receipt: string): Promise<boolean> {
    return (
      (await this.redis.eval(
        `
      local now = redis.call('TIME')
      local expires = redis.call('ZSCORE', KEYS[1], ARGV[1])
      if not expires or tonumber(expires) <= tonumber(now[1]) then return 0 end
      redis.call('ZADD', KEYS[1], 'XX', now[1] + 60, ARGV[1])
      return 1
      `,
        1,
        this.processingKey,
        receipt,
      )) === 1
    );
  }

  async acknowledge(receipt: string): Promise<void> {
    await this.redis.zrem(this.processingKey, receipt);
  }

  async recover(): Promise<void> {
    await this.redis.eval(
      `
      local now = redis.call('TIME')
      local receipts = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now[1], 'LIMIT', 0, 100)
      for _, receipt in ipairs(receipts) do
        redis.call('RPUSH', KEYS[1], string.sub(receipt, 37))
        redis.call('ZREM', KEYS[2], receipt)
      end
      `,
      2,
      this.key,
      this.processingKey,
    );
  }

  /**
   * Non-blocking pop from the head of the queue.
   * Returns null if the queue is empty.
   */
  async tryDequeue(): Promise<Job | null> {
    const result = await this.redis.lpop(this.key);
    if (!result) {
      return null;
    }
    return JSON.parse(result) as Job;
  }

  /**
   * Peek at the head of the queue without removing it.
   */
  async peek(): Promise<Job | null> {
    const result = await this.redis.lindex(this.key, 0);
    if (!result) {
      return null;
    }
    return JSON.parse(result) as Job;
  }

  /**
   * Return the current length of the queue.
   */
  async size(): Promise<number> {
    return this.redis.llen(this.key);
  }

  /**
   * Remove a queued job by ID.
   */
  async remove(jobId: string): Promise<boolean> {
    const members = await this.redis.lrange(this.key, 0, -1);
    for (const member of members) {
      const job = JSON.parse(member) as Job;
      if (job.id === jobId) {
        return (await this.redis.lrem(this.key, 1, member)) > 0;
      }
    }
    return false;
  }

  /**
   * Acquire a distributed lock on a job using SET NX EX.
   * Returns true if the lock was acquired.
   */
  async acquireLock(jobId: string, workerId: string, ttlSeconds: number = 30): Promise<boolean> {
    const key = `${this.lockPrefix}${jobId}`;
    const result = await this.redis.set(key, workerId, 'EX', ttlSeconds, 'NX');
    return result === 'OK';
  }

  /**
   * Release a job lock. Only releases if the lock is held by the given worker.
   */
  async releaseLock(jobId: string, workerId: string): Promise<boolean> {
    const key = `${this.lockPrefix}${jobId}`;
    const script = `
      if redis.call("GET", KEYS[1]) == ARGV[1] then
        return redis.call("DEL", KEYS[1])
      else
        return 0
      end
    `;
    const result = await this.redis.eval(script, 1, key, workerId);
    return result === 1;
  }

  /**
   * Extend a lock's TTL. Only extends if the lock is held by the given worker.
   */
  async extendLock(jobId: string, workerId: string, ttlSeconds: number = 30): Promise<boolean> {
    const key = `${this.lockPrefix}${jobId}`;
    const script = `
      if redis.call("GET", KEYS[1]) == ARGV[1] then
        return redis.call("EXPIRE", KEYS[1], ARGV[2])
      else
        return 0
      end
    `;
    const result = await this.redis.eval(script, 1, key, workerId, ttlSeconds);
    return result === 1;
  }

  /**
   * Find jobs left in the processing set after their worker lock expired.
   */
  async findExpiredLocks(): Promise<string[]> {
    const keys = await this.redis.keys('processing:job:*');
    const orphaned: string[] = [];

    for (const key of keys) {
      const jobId = key.replace('processing:job:', '');
      const lockExists = await this.redis.exists(`${this.lockPrefix}${jobId}`);
      if (lockExists === 0) {
        orphaned.push(jobId);
      }
    }

    return orphaned;
  }
}
