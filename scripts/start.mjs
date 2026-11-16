import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
if (existsSync('.env')) process.loadEnvFile('.env');
if (!process.env.JWT_SECRET || process.env.JWT_SECRET.length < 32)
  throw new Error('Set JWT_SECRET to at least 32 characters in .env');
const children = [];
let stopping = false;
function stop(code = 0) {
  if (stopping) return;
  stopping = true;
  for (const child of children) child.kill('SIGTERM');
  process.exitCode = code;
  const deadline = setTimeout(() => {
    for (const child of children)
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
  }, 10000);
  deadline.unref();
}
for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, () => stop());
for (const service of [
  'state-manager',
  'scheduler',
  'api-gateway',
  'notifier',
  'metrics-exporter',
  'worker-email',
  'worker-image',
  'worker-data',
]) {
  const child = spawn(process.execPath, [`services/${service}/dist/index.js`], {
    stdio: 'inherit',
    env: process.env,
  });
  children.push(child);
  child.on('error', (error) => {
    console.error(error);
    stop(1);
  });
  child.on('exit', (code) => {
    if (!stopping) stop(code || 1);
  });
}
