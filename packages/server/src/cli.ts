import { pathToFileURL } from 'node:url';
import { createCoagentServer, type CoagentServer } from './index.js';

function parsePort(value: string | undefined, fallback: number): number {
  if (value === undefined || value === '') return fallback;
  const parsed = Number.parseInt(value, 10);
  return Number.isNaN(parsed) ? fallback : parsed;
}

export async function main(): Promise<CoagentServer> {
  const handle = await createCoagentServer({
    port: parsePort(process.env.PORT, 8787),
    verbose:
      process.env.COAGENT_VERBOSE === '1' || process.env.COAGENT_TS_VERBOSE === '1',
  });

  console.log(`coagent server ${handle.url} ws ${handle.wsUrl}`);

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
