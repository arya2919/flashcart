import fs from 'node:fs/promises';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { runConsistencyAudit } from './audit.js';
import { loadConfig, type ConsoleConfig } from './config.js';
import {
  DemoBusyError,
  fetchAdminOrderTimeline,
  runDuplicatePreventionDemo,
  runLastItemDemo,
  runPaymentDeclineDemo,
  runPaymentTimeoutRecoveryDemo,
} from './demos.js';
import { collectSystemHealth } from './health.js';
import { collectLiveMetrics } from './metrics.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC_DIR = path.resolve(__dirname, '../public');

const MIME_TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
};

function sendJson(res: http.ServerResponse, status: number, payload: unknown) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(payload));
}

async function readJsonBody(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (!raw) return {};
  return JSON.parse(raw) as Record<string, unknown>;
}

export function createConsoleServer(config: ConsoleConfig): http.Server {
  return http.createServer(async (req, res) => {
    const url = new URL(req.url || '/', `http://${config.host}:${config.port}`);
    const method = req.method || 'GET';

    try {
      if (method === 'GET' && url.pathname === '/console-api/health') {
        return sendJson(res, 200, await collectSystemHealth(config));
      }

      if (method === 'GET' && url.pathname === '/console-api/metrics') {
        return sendJson(res, 200, await collectLiveMetrics(config));
      }

      if (method === 'POST' && url.pathname === '/console-api/demos/last-item') {
        const body = await readJsonBody(req);
        const contenders = typeof body.contenders === 'number' ? body.contenders : 15;
        return sendJson(res, 200, await runLastItemDemo(config, contenders));
      }

      if (method === 'POST' && url.pathname === '/console-api/demos/duplicate') {
        const body = await readJsonBody(req);
        const attempts = typeof body.attempts === 'number' ? body.attempts : 10;
        return sendJson(res, 200, await runDuplicatePreventionDemo(config, attempts));
      }

      if (method === 'POST' && url.pathname === '/console-api/demos/payment-decline') {
        return sendJson(res, 200, await runPaymentDeclineDemo(config));
      }

      if (method === 'POST' && url.pathname === '/console-api/demos/payment-timeout') {
        return sendJson(res, 200, await runPaymentTimeoutRecoveryDemo(config));
      }

      if (method === 'GET' && url.pathname.startsWith('/console-api/timeline/')) {
        const orderId = decodeURIComponent(url.pathname.slice('/console-api/timeline/'.length));
        if (!/^[0-9a-f-]{36}$/i.test(orderId)) {
          return sendJson(res, 400, { error: 'Invalid order UUID' });
        }
        return sendJson(res, 200, await fetchAdminOrderTimeline(config, orderId));
      }

      if (method === 'POST' && url.pathname === '/console-api/audit') {
        const body = await readJsonBody(req);
        const prefix = typeof body.skuPrefix === 'string' ? body.skuPrefix : 'DEMO-';
        return sendJson(res, 200, await runConsistencyAudit(config, prefix));
      }

      // Static dashboard files
      if (method === 'GET') {
        const relPath = url.pathname === '/' ? 'index.html' : url.pathname.replace(/^\/+/, '');
        const safePath = path.resolve(PUBLIC_DIR, relPath);
        if (!safePath.startsWith(PUBLIC_DIR)) {
          res.writeHead(403);
          res.end('Forbidden');
          return;
        }
        const content = await fs.readFile(safePath);
        const ext = path.extname(safePath);
        res.writeHead(200, { 'Content-Type': MIME_TYPES[ext] || 'application/octet-stream' });
        res.end(content);
        return;
      }

      sendJson(res, 404, { error: 'Not Found' });
    } catch (err) {
      if (err instanceof DemoBusyError) {
        return sendJson(res, 409, { error: err.message });
      }
      sendJson(res, 500, { error: err instanceof Error ? err.message : 'Internal error' });
    }
  });
}

// Direct CLI entrypoint
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const config = loadConfig();
  if (!config.enabled) {
    console.error(
      'ERROR: Engineering Demo Console is disabled by default. Set DEMO_CONSOLE_ENABLED=true (local development only).',
    );
    process.exit(1);
  }
  const server = createConsoleServer(config);
  server.listen(config.port, config.host, () => {
    console.log(`FlashCart Engineering Demo Console running at http://${config.host}:${config.port}`);
    console.log('Local loopback only (127.0.0.1). Admin tokens are kept strictly server-side.');
  });
}
