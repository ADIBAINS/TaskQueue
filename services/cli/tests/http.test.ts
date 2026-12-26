import { afterEach, expect, it, vi } from 'vitest';
import { APIClient } from '../src/http.js';

afterEach(() => vi.unstubAllGlobals());

it('obtains a local session once and reuses it for protected jobs', async () => {
  const fetch = vi
    .fn()
    .mockResolvedValueOnce(Response.json({ token: 'local' }))
    .mockResolvedValueOnce(Response.json({ jobs: [] }))
    .mockResolvedValueOnce(Response.json({ jobs: [] }));
  vi.stubGlobal('fetch', fetch);
  const origin = 'http://localhost:3000';
  const client = new APIClient(origin);
  await client.request('GET', '/jobs', { authenticated: true });
  await client.request('GET', '/jobs', { authenticated: true });
  expect(fetch).toHaveBeenCalledTimes(3);
  expect(fetch).toHaveBeenNthCalledWith(
    1,
    origin + '/console/local-session',
    expect.objectContaining({ method: 'POST', headers: { Origin: origin }, redirect: 'error' }),
  );
  expect(fetch).toHaveBeenNthCalledWith(
    3,
    origin + '/jobs',
    expect.objectContaining({
      headers: expect.objectContaining({ Authorization: 'Bearer local' }),
    }),
  );
});

it.each(['https://example.com', 'http://localhost.example.org', 'http://localhost:3000/proxy'])(
  'does not request local credentials from %s',
  async (url) => {
    const fetch = vi.fn();
    vi.stubGlobal('fetch', fetch);
    await expect(
      new APIClient(url).request('GET', '/jobs', { authenticated: true }),
    ).rejects.toThrow('Authentication required');
    expect(fetch).not.toHaveBeenCalled();
  },
);

it('uses an explicit token without attempting local sign-in', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ jobs: [] }));
  vi.stubGlobal('fetch', fetch);
  await new APIClient('http://127.0.0.1:3000', 'explicit').request('GET', '/jobs', {
    authenticated: true,
  });
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch).toHaveBeenCalledWith(
    'http://127.0.0.1:3000/jobs',
    expect.objectContaining({
      headers: expect.objectContaining({ Authorization: 'Bearer explicit' }),
    }),
  );
});
