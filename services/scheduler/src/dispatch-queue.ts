import type { EnqueuedJob, Job } from '@taskqueue/shared';
import type { getRedisClient } from '@taskqueue/shared';

type Redis = ReturnType<typeof getRedisClient>;

const READY = 'scheduler:ready';
const DELAYED = 'scheduler:delayed';

export class DispatchQueue {
  constructor(private readonly redis: Redis) {}

  async add(job: Job, due?: number): Promise<void> {
    const id = job.dispatchId ?? job.id;
    const attempt = job.retryCount ?? 0;
    const item: EnqueuedJob = { job, priority: job.priority, enqueuedAt: Date.now() };
    await this.redis.eval(
      `
      if redis.call('EXISTS', KEYS[1]) == 1 then return end
      redis.call('ZADD', KEYS[2], ARGV[1], ARGV[2])
      redis.call('SET', KEYS[1], '1', 'EX', 604800)
      `,
      2,
      `scheduler:seen:${id}:${attempt}`,
      due === undefined ? READY : DELAYED,
      due ?? this.score(item),
      JSON.stringify(item),
    );
  }

  private score(item: EnqueuedJob): number {
    return item.priority * 1e14 + item.enqueuedAt;
  }

  async promote(): Promise<void> {
    // Include delayed entries written by the previous scheduler version.
    await this.redis.eval(
      `
      for i = 2, #KEYS do
        for _, raw in ipairs(redis.call('ZRANGEBYSCORE', KEYS[i], '-inf', ARGV[1], 'LIMIT', 0, 100)) do
          local item = cjson.decode(raw)
          redis.call('ZADD', KEYS[1], item.priority * 1e14 + item.enqueuedAt, raw)
          redis.call('ZREM', KEYS[i], raw)
        end
      end
      `,
      3,
      READY,
      DELAYED,
      'delayed:scheduler',
      Date.now(),
    );
  }

  async ready(limit: number): Promise<string[]> {
    return this.redis.zrange(READY, 0, limit - 1);
  }

  async remove(raw: string): Promise<void> {
    await this.redis.zrem(READY, raw);
  }

  async dispatch(raw: string, job: Job): Promise<void> {
    await this.redis.eval(
      `
      if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
        redis.call('RPUSH', KEYS[2], ARGV[2])
        redis.call('ZREM', KEYS[1], ARGV[1])
        redis.pcall('INCR', KEYS[3])
      end
      `,
      3,
      READY,
      `queue:${job.type}`,
      `metrics:${job.type}:enqueued`,
      raw,
      JSON.stringify(job),
    );
  }

  async size(): Promise<number> {
    return this.redis.zcard(READY);
  }

  async delayedSize(): Promise<number> {
    const [count, legacy] = await Promise.all([
      this.redis.zcard(DELAYED),
      this.redis.zcard('delayed:scheduler'),
    ]);
    return count + legacy;
  }
}
