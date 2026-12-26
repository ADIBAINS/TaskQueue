import { createInterface } from 'node:readline/promises';
import { getInteger, getString } from './args.js';
import { readJSONValue } from './input.js';
import type { ParsedArgs } from './types.js';

export const jobTypes = ['email', 'image', 'data'] as const;
export type JobType = (typeof jobTypes)[number];
const operations = ['validate', 'aggregate', 'transform', 'export', 'cleanup'];
const formats = ['jpeg', 'png', 'webp', 'avif'];
const jobFields = {
  email: ['to', 'subject', 'body'],
  image: ['url', 'width', 'height', 'format'],
  data: ['operation', 'dataset', 'query', 'limit'],
};
const fields = Object.values(jobFields).flat();

export function requireJobType(value: string): JobType {
  if (!jobTypes.includes(value as JobType))
    throw new Error('Job type must be email, image, or data');
  return value as JobType;
}

function required(args: ParsedArgs, name: string): string {
  const value = getString(args, name)?.trim();
  if (!value) throw new Error(`Missing required option: --${name}`);
  return value;
}

function typedPayload(type: JobType, args: ParsedArgs): Record<string, unknown> {
  if (type === 'email') {
    const body = getString(args, 'body');
    return {
      to: required(args, 'to'),
      subject: required(args, 'subject'),
      ...(body !== undefined && { body }),
    };
  }
  if (type === 'image') {
    const format = getString(args, 'format');
    if (format && !formats.includes(format))
      throw new Error(`Option --format must be ${formats.join(', ')}`);
    return {
      url: required(args, 'url'),
      width: getInteger(args, 'width', { min: 1, max: 10000 }),
      height: getInteger(args, 'height', { min: 1, max: 10000 }),
      format,
    };
  }
  const operation = getString(args, 'operation') ?? 'validate';
  if (!operations.includes(operation))
    throw new Error(`Option --operation must be ${operations.join(', ')}`);
  const dataset = ['aggregate', 'transform'].includes(operation)
    ? required(args, 'dataset')
    : getString(args, 'dataset');
  const query = operation === 'transform' ? required(args, 'query') : getString(args, 'query');
  const limit = getInteger(args, 'limit', { min: 1, max: Number.MAX_SAFE_INTEGER });
  if (limit !== undefined && operation !== 'export')
    throw new Error('Option --limit requires --operation export');
  return { operation, dataset, query, limit };
}

export async function submissionInput(
  args: ParsedArgs,
  shortcut: boolean,
): Promise<{ type: JobType; payload: Record<string, unknown> }> {
  const rawType = args.positionals[2];
  const inline = getString(args, 'payload');
  const file = getString(args, 'payload-file');
  const direct = fields.some((name) => getString(args, name) !== undefined);

  if (inline !== undefined || file !== undefined) {
    if (direct)
      throw new Error('Option --payload and --payload-file cannot be combined with job fields');
    if (!rawType) throw new Error('Missing required argument: job type');
    return { type: requireJobType(rawType), payload: await readJSONValue(inline, file) };
  }
  if (direct) {
    if (!rawType) throw new Error('Missing required argument: job type');
    const type = requireJobType(rawType);
    const validFields = jobFields[type];
    const unexpected = fields.find(
      (field) => getString(args, field) !== undefined && !validFields.includes(field),
    );
    if (unexpected) throw new Error(`Option --${unexpected} cannot be used for a ${type} job`);
    return { type, payload: typedPayload(type, args) };
  }

  if (
    process.stdin.isTTY &&
    process.stderr.isTTY &&
    args.options.json !== true &&
    args.options.quiet !== true &&
    (shortcut || !rawType)
  ) {
    return promptForJob(rawType);
  }
  if (!rawType)
    throw new Error('Missing required argument: job type. Use submit --help for examples.');
  const type = requireJobType(rawType);
  return { type, payload: shortcut ? typedPayload(type, args) : {} };
}

async function promptForJob(
  rawType?: string,
): Promise<{ type: JobType; payload: Record<string, unknown> }> {
  const prompt = createInterface({ input: process.stdin, output: process.stderr });
  const abort = new AbortController();
  prompt.on('SIGINT', () => abort.abort());
  async function ask(label: string, options: string[] = [], fallback?: string): Promise<string> {
    while (true) {
      const choices = options.length ? ` (${options.join('/')})` : '';
      const defaultLabel =
        fallback === undefined ? '' : fallback ? ` [${fallback}]` : ' [optional]';
      const answer = (
        await prompt.question(`${label}${choices}${defaultLabel}: `, { signal: abort.signal })
      ).trim();
      const value = answer || fallback;
      if (value !== undefined && (!options.length || options.includes(value))) return value;
      process.stderr.write(
        options.length ? 'Choose one of the listed options.\n' : 'This field is required.\n',
      );
    }
  }

  try {
    const type = requireJobType(rawType ?? (await ask('Job type', [...jobTypes], 'data')));
    const options: ParsedArgs['options'] = {};
    if (type === 'email') {
      options.to = await ask('Recipient');
      options.subject = await ask('Subject');
      options.body = await ask('Message', [], '');
    } else if (type === 'image') {
      options.url = await ask('Image URL');
      options.width = await ask('Width in pixels', [], '800');
      options.height = await ask('Height in pixels', [], '600');
      options.format = await ask('Format', formats, 'jpeg');
    } else {
      options.operation = await ask('Operation', operations, 'validate');
      if (['aggregate', 'transform'].includes(options.operation))
        options.dataset = await ask('Dataset');
      if (options.operation === 'export') options.limit = await ask('Row limit', [], '10000');
      if (options.operation === 'transform') options.query = await ask('Query');
    }
    return { type, payload: typedPayload(type, { positionals: [], options }) };
  } catch (err) {
    if (abort.signal.aborted) throw new Error('Submission cancelled');
    throw err;
  } finally {
    prompt.close();
  }
}
