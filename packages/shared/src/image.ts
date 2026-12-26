export const uploadTTL = 3600;
export const outputTTL = 86400;
export const uploadKey = (id: string) => `image:input:${id}`;
export const outputKey = (id: string) => `image:output:${id}`;

export function isRaster(bytes: Buffer): boolean {
  return (
    bytes.subarray(0, 8).equals(Buffer.from('89504e470d0a1a0a', 'hex')) ||
    bytes.subarray(0, 3).equals(Buffer.from('ffd8ff', 'hex')) ||
    (bytes.toString('latin1', 0, 4) === 'RIFF' && bytes.toString('latin1', 8, 12) === 'WEBP')
  );
}

export function imageOptions(payload: Record<string, unknown>) {
  const { uploadId, appName, color, width, height, format, quality = 80 } = payload;
  if (
    typeof uploadId !== 'string' ||
    !/^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/.test(uploadId)
  )
    throw new Error('Invalid upload ID');
  if (format === 'zip') {
    if (
      typeof appName !== 'string' ||
      !appName.trim() ||
      appName.length > 60 ||
      typeof color !== 'string' ||
      !/^#[0-9a-f]{6}$/i.test(color)
    )
      throw new Error('Enter an app name and a six-digit hex color');
    return { uploadId, format, appName: appName.trim(), color } as const;
  }
  if (format !== 'webp' && format !== 'png' && format !== 'jpeg' && format !== 'avif')
    throw new Error('Unsupported output format');
  const valid = (v: unknown, max: number): v is number =>
    typeof v === 'number' && Number.isInteger(v) && v >= 1 && v <= max;
  if (!valid(width, 4096) || !valid(height, 4096) || !valid(quality, 100))
    throw new Error('Use dimensions from 1 to 4096 pixels and quality from 1 to 100');
  return { uploadId, format, width, height, quality } as const;
}
