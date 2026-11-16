import { describe, expect, it } from 'vitest';
import { canTransition } from '../src/transitions.js';
describe('out-of-order lifecycle events', () => {
  it('does not reopen terminal jobs when RUNNING or QUEUED arrives late', () => {
    for (const status of ['SUCCESS', 'DEAD', 'CANCELLED'] as const) {
      expect(canTransition(status, 'RUNNING')).toBe(false);
      expect(canTransition(status, 'QUEUED')).toBe(false);
    }
  });
  it('does not apply duplicate failures or move an executing job backward', () => {
    expect(canTransition('FAILED', 'FAILED')).toBe(false);
    expect(canTransition('RUNNING', 'QUEUED')).toBe(false);
    expect(canTransition('QUEUED', 'SCHEDULED')).toBe(false);
  });
  it('allows retry dispatch and normal execution', () => {
    expect(canTransition('FAILED', 'QUEUED')).toBe(true);
    expect(canTransition('FAILED', 'RUNNING')).toBe(true);
    expect(canTransition('RUNNING', 'DEAD')).toBe(true);
    expect(canTransition('RUNNING', 'SUCCESS')).toBe(true);
  });
});
