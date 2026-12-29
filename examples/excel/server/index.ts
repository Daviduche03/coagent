import { existsSync } from 'node:fs';
import * as path from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';
import express from 'express';
import { createCoagentServer, type CoagentServer } from '@coagent/server';
import { registerDemoRoutes } from './demo-routes.js';

function parsePort(value: string | undefined, fallback: number): number {
  if (value === undefined || value === '') return fallback;
  const parsed = Number.parseInt(value, 10);
  return Number.isNaN(parsed) ? fallback : parsed;
}

export async function main(): Promise<CoagentServer> {
  const handle = await createCoagentServer({
    port: parsePort(process.env.PORT, 8787),
    verbose: process.env.COAGENT_VERBOSE === '1',
  });

  registerDemoRoutes(handle.app, {
    coagentWsUrl: handle.wsUrl,
    createTransport: () => handle.attachment.createTransport(),
    roomId: 'excel-demo',
  });

  // Serve the built Vite frontend (pnpm --filter excel-demo build) when present.
  const here = path.dirname(fileURLToPath(import.meta.url));
  const frontendDist = path.resolve(here, '..', 'dist');
  if (existsSync(frontendDist)) {
    handle.app.use(express.static(frontendDist));
  }

  console.log(`excel-demo server ${handle.url} ws ${handle.wsUrl}`);

  let exiting = false;
  const shutdown = async (): Promise<void> => {
    if (exiting) return;
    exiting = true;
    try {
      await handle.stop();
    } finally {
      process.exit(0);
    }
  };
  process.once('SIGINT', () => void shutdown());
  process.once('SIGTERM', () => void shutdown());

  return handle;
}

const entry = process.argv[1] ? pathToFileURL(process.argv[1]).href : null;
if (entry !== null && entry === import.meta.url) {
  main().catch((err: unknown) => {
    console.error(err);
    process.exit(1);
  });
}
