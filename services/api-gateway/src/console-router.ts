import { resolve } from 'node:path';
import express from 'express';
import jwt from 'jsonwebtoken';

export function localConsoleEnabled(): boolean {
  return process.env.TASKQUEUE_LOCAL_CONSOLE === '1' && process.env.NODE_ENV !== 'production';
}

export function consoleRouter(secret: string, local: boolean): express.Router {
  const router = express.Router();
  router.use(express.static(resolve(__dirname, 'console')));
  if (local) {
    router.post('/local-session', (req, res) => {
      const host = req.headers.host;
      const port = req.socket.localPort;
      const suffix = port === 80 ? '' : `:${port}`;
      if (
        !host ||
        ![`localhost${suffix}`, `127.0.0.1${suffix}`].includes(host) ||
        req.headers.origin !== `http://${host}` ||
        req.socket.remoteAddress !== '127.0.0.1' ||
        Object.keys(req.headers).some(
          (name) => name === 'forwarded' || name.startsWith('x-forwarded-'),
        )
      ) {
        res.sendStatus(403);
        return;
      }
      res.set('Cache-Control', 'no-store').json({
        token: jwt.sign({ client: 'local-console' }, secret, { expiresIn: '15m' }),
      });
    });
  }
  return router;
}
