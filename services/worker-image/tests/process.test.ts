import { describe, expect, it } from 'vitest';
import { unzipSync, strFromU8 } from 'fflate';
import sharp from 'sharp';
import { imageOptions } from '@taskqueue/shared';
import { processUpload } from '../src/process';

const uploadId = '74ed29b9-c057-49ef-b234-2bae7a962f89';
const kit = { uploadId, format: 'zip', appName: 'My notes', color: '#226688' };
const input = sharp({ create: { width: 200, height: 100, channels: 4, background: '#ff0000' } })
  .png()
  .toBuffer();

describe('uploaded image processing', () => {
  it('packages an installable manifest, fallback and correctly sized icons', async () => {
    const files = unzipSync(await processUpload(await input, imageOptions(kit)));
    const manifest = JSON.parse(strFromU8(files['manifest.webmanifest']!));
    expect(manifest).toMatchObject({
      name: 'My notes',
      scope: './',
      display: 'standalone',
      theme_color: kit.color,
    });
    for (const icon of [...manifest.icons, { src: 'apple-touch-icon.png', sizes: '180x180' }]) {
      const size = parseInt(icon.sizes, 10);
      expect(await sharp(files[icon.src]).metadata()).toMatchObject({
        format: 'png',
        width: size,
        height: size,
      });
    }
    const mask = await sharp(files['maskable-512.png']).removeAlpha().raw().toBuffer();
    expect([...mask.subarray(0, 3)]).toEqual([34, 102, 136]);
    expect(strFromU8(files['sw.js']!)).toContain('navigate');
    expect(strFromU8(files['README.txt']!)).toContain('serviceWorker.register');
  });

  it.each(['jpeg', 'webp', 'avif', 'png'])(
    'converts to %s within bounds and keeps aspect ratio',
    async (format) => {
      const output = await processUpload(
        await input,
        imageOptions({ uploadId, format, width: 100, height: 90 }),
      );
      expect(await sharp(output).metadata()).toMatchObject({
        format: format === 'avif' ? 'heif' : format,
        width: 100,
        height: 50,
      });
    },
  );

  it('rejects unsupported formats, malformed parameters and non-image input', async () => {
    for (const overrides of [
      { format: 'svg' },
      { appName: ' ' },
      { color: 'red' },
      { uploadId: '../bad' },
      { format: 'png', width: 5000, height: 1 },
    ])
      expect(() => imageOptions({ ...kit, ...overrides })).toThrow();
    await expect(processUpload(Buffer.from('<svg/>'), imageOptions(kit))).rejects.toThrow(
      'Expected',
    );
  });
});
