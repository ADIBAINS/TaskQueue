import { once } from 'node:events';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import express from 'express';
import jwt from 'jsonwebtoken';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { consoleRouter, localConsoleEnabled } from '../src/console-router';

const secret = 'test-secret'.repeat(4);
let server: Server;

async function start(enabled: boolean) {
  const app = express();
  app.use('/console', consoleRouter(secret, enabled));
  server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address() as AddressInfo;
  return `http://127.0.0.1:${port}`;
}

afterEach(() => {
  server?.close();
  vi.unstubAllEnvs();
});

describe('console', () => {
  it('serves assets without enabling local authentication by default or in production', async () => {
    vi.stubEnv('TASKQUEUE_LOCAL_CONSOLE', undefined);
    expect(localConsoleEnabled()).toBe(false);
    vi.stubEnv('TASKQUEUE_LOCAL_CONSOLE', '1');
    expect(localConsoleEnabled()).toBe(true);
    vi.stubEnv('NODE_ENV', 'production');
    const origin = await start(localConsoleEnabled());
    for (const asset of ['', 'console.js', 'console.css', 'tokens.css', 'favicon.svg']) {
      const response = await fetch(`${origin}/console/${asset}`);
      expect(response.status).toBe(200);
      expect(await response.text()).toBeTruthy();
    }
    const response = await fetch(`${origin}/console/local-session`, {
      method: 'POST',
      headers: { origin },
    });
    expect(response.status).toBe(404);
  });

  it('issues a short-lived uncached token only to direct same-origin requests', async () => {
    const origin = await start(true);
    const request = (headers: Record<string, string>) =>
      fetch(`${origin}/console/local-session`, { method: 'POST', headers });
    expect((await request({})).status).toBe(403);
    expect((await request({ origin: 'https://example.org' })).status).toBe(403);
    expect((await request({ origin, 'x-forwarded-for': '127.0.0.1' })).status).toBe(403);
    expect((await request({ origin, forwarded: 'for=127.0.0.1' })).status).toBe(403);
    const response = await request({ origin });
    expect(response.headers.get('cache-control')).toBe('no-store');
    const { token } = await response.json();
    const claims = jwt.verify(token, secret) as jwt.JwtPayload;
    expect(claims.client).toBe('local-console');
    expect(claims.exp! - claims.iat!).toBe(900);
  });
});
