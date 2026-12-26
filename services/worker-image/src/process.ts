import sharp from 'sharp';
import { strToU8, zipSync } from 'fflate';
import { imageOptions, isRaster } from '@taskqueue/shared';

const offlineWorker = `self.addEventListener('fetch', (event) => {
  if (event.request.mode !== 'navigate' || event.request.method !== 'GET') return;
  event.respondWith(fetch(event.request).catch(() => new Response(
    '<meta name="viewport" content="width=device-width"><h1>You are offline</h1><p>Reconnect and refresh to open this app.</p>',
    { headers: { 'Content-Type': 'text/html; charset=utf-8' } }
  )));
});`;

function instructions(color: string) {
  return `Copy the files beside your app's entry page in its public directory.
If you have an existing service worker or manifest, merge changes instead of overwriting it.
These examples assume the app is hosted at /. For a subdirectory prefix each absolute
path below with the app's base path. Keep the manifest and icons together.

Add inside <head>:
<link rel="manifest" href="/manifest.webmanifest">
<link rel="apple-touch-icon" href="/apple-touch-icon.png">
<meta name="theme-color" content="${color}">

Add to your frontend JavaScript:
if ('serviceWorker' in navigator) navigator.serviceWorker.register('/sw.js');

Serve over HTTPS or localhost. Verify the manifest and worker in browser developer tools.
Install from the browser menu or use Share → Add to Home Screen on iPhone.
The worker provides an offline notice. It does not cache application data.
`;
}

export async function processUpload(input: Buffer, options: ReturnType<typeof imageOptions>) {
  if (!isRaster(input)) throw new Error('Expected a JPEG, PNG or WebP image');
  const image = sharp(input, { limitInputPixels: 32_000_000 }).rotate();
  if (options.format !== 'zip') {
    const { width, height, format, quality } = options;
    return image
      .resize(width, height, { fit: 'inside', withoutEnlargement: true })
      .toFormat(format, format === 'png' ? {} : { quality })
      .toBuffer();
  }

  const { appName, color } = options;
  const icons = [
    { src: 'icon-192.png', sizes: '192x192', type: 'image/png' },
    { src: 'icon-512.png', sizes: '512x512', type: 'image/png' },
    { src: 'maskable-512.png', sizes: '512x512', type: 'image/png', purpose: 'maskable' },
  ];
  const manifest = {
    name: appName,
    short_name: Array.from(appName).slice(0, 12).join(''),
    start_url: './',
    scope: './',
    display: 'standalone',
    background_color: color,
    theme_color: color,
    icons,
  };
  const logo = await image
    .resize(512, 512, { fit: 'contain', background: color })
    .flatten({ background: color })
    .png()
    .toBuffer();
  const resize = (size: number) => sharp(logo).resize(size, size);
  return Buffer.from(
    zipSync(
      {
        'manifest.webmanifest': strToU8(JSON.stringify(manifest, null, 2)),
        'sw.js': strToU8(offlineWorker),
        'README.txt': strToU8(instructions(color)),
        'icon-512.png': logo,
        'icon-192.png': await resize(192).png().toBuffer(),
        'apple-touch-icon.png': await resize(180).png().toBuffer(),
        'maskable-512.png': await resize(288)
          .extend({ top: 112, right: 112, bottom: 112, left: 112, background: color })
          .png()
          .toBuffer(),
      },
      { level: 0 },
    ),
  );
}
