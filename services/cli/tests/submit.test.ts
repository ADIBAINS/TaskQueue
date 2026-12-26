import { describe, expect, it } from 'vitest';
import { parseArgs } from '../src/args.js';
import { submissionInput } from '../src/submit.js';

describe('simple job submission', () => {
  it('accepts email fields without a JSON payload', async () => {
    const args = parseArgs([
      'job',
      'submit',
      'email',
      '--to',
      'test@example.com',
      '--subject=Hello',
    ]);
    await expect(submissionInput(args, true)).resolves.toEqual({
      type: 'email',
      payload: { to: 'test@example.com', subject: 'Hello' },
    });
  });

  it('requires the dataset and query for a transform', async () => {
    const args = parseArgs([
      'job',
      'submit',
      'data',
      '--operation',
      'transform',
      '--dataset',
      'events',
    ]);
    await expect(submissionInput(args, true)).rejects.toThrow('--query');
  });

  it('rejects fields belonging to another worker', async () => {
    const args = parseArgs(['job', 'submit', 'image', '--subject', 'Test']);
    await expect(submissionInput(args, true)).rejects.toThrow('--subject cannot be used');
  });

  it('still accepts a raw JSON payload', async () => {
    const args = parseArgs(['job', 'submit', 'image', '--payload', '{"operations":["resize"]}']);
    await expect(submissionInput(args, true)).resolves.toEqual({
      type: 'image',
      payload: { operations: ['resize'] },
    });
  });
});

describe('worker options', () => {
  const submit = (...args: string[]) =>
    submissionInput(parseArgs(['job', 'submit', ...args]), true);

  it('sends numeric image dimensions and validates their bounds', async () => {
    await expect(
      submit('image', '--url', 'https://example.com/image', '--width', '400', '--height', '300'),
    ).resolves.toMatchObject({ payload: { width: 400, height: 300 } });
    await expect(
      submit('image', '--url', 'https://example.com/image', '--width', '10001'),
    ).rejects.toThrow('--width');
  });

  it('only permits a positive row limit for export', async () => {
    await expect(submit('data', '--operation', 'export', '--limit', '500')).resolves.toMatchObject({
      payload: { operation: 'export', limit: 500 },
    });
    await expect(submit('data', '--operation', 'export', '--limit', '0')).rejects.toThrow(
      '--limit',
    );
    await expect(submit('data', '--operation', 'validate', '--limit', '1')).rejects.toThrow(
      '--operation export',
    );
  });

  it('rejects mixed raw and typed payloads', async () => {
    await expect(submit('data', '--payload', '{}', '--operation', 'validate')).rejects.toThrow(
      'cannot be combined',
    );
  });
});
