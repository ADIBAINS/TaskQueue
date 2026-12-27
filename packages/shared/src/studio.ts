export const csvInputKey = (id: string) => `csv:input:${id}`;
export const csvOutputKey = (id: string) => `csv:output:${id}`;

export function isUploadId(value: unknown): value is string {
  return typeof value === 'string' && /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/.test(value);
}

export function csvOptions(payload: Record<string, unknown>) {
  const { uploadId, delimiter = ',', deduplicate = false } = payload;
  if (!isUploadId(uploadId)) throw new Error('Invalid upload ID');
  if (delimiter !== ',' && delimiter !== ';' && delimiter !== '\t')
    throw new Error('Choose a comma, semicolon or tab delimiter');
  if (typeof deduplicate !== 'boolean') throw new Error('Invalid deduplication option');
  return { uploadId, delimiter, deduplicate };
}

export function emailOptions(payload: Record<string, unknown>) {
  const { to, subject, body } = payload;
  if (
    typeof to !== 'string' ||
    to.length > 254 ||
    !/^[^\s@<>,;]+@[^\s@<>,;]+\.[^\s@<>,;]+$/.test(to)
  )
    throw new Error('Enter a single recipient email address');
  if (
    typeof subject !== 'string' ||
    !subject.trim() ||
    subject.length > 160 ||
    /[\r\n]/.test(subject)
  )
    throw new Error('Enter a subject of up to 160 characters');
  if (typeof body !== 'string' || !body.trim() || body.length > 10000)
    throw new Error('Enter a message of up to 10,000 characters');
  return { to, subject, text: body };
}
