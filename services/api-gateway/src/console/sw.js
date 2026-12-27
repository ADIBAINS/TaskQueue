// Only public application assets belong here. Never cache API responses or files.
const version = 'taskqueue-shell-v2';
const assets = [
  './',
  './console.css',
  './tokens.css',
  './console.js',
  './favicon.svg?v=round',
  './favicon-32.png',
  './manifest.webmanifest',
  './icon-180.png',
  './icon-192.png',
  './icon-512.png',
];
const urls = new Set(assets.map((path) => new URL(path, self.registration.scope).href));
self.addEventListener('install', (event) => {
  event.waitUntil(caches.open(version).then((cache) => cache.addAll(assets)));
});
self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(
          keys
            .filter((key) => key.startsWith('taskqueue-shell-') && key !== version)
            .map((key) => caches.delete(key)),
        ),
      ),
  );
});
self.addEventListener('fetch', (event) => {
  if (event.request.method !== 'GET' || !urls.has(event.request.url)) return;
  event.respondWith(
    fetch(event.request).catch(async () => (await caches.open(version)).match(event.request)),
  );
});
