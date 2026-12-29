import { randomUUID } from 'node:crypto';
import type { Server as HttpServer, IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import express, { type Express } from 'express';
import { WebSocket, WebSocketServer, type RawData } from 'ws';
import {
  CoagentEngine,
  type CoagentConfig,
  type CoagentHealth,
} from '@coagent/native';

export type { CoagentConfig, CoagentHealth };

export interface ContextEvent {
  room_id: string;
  actor_id: string;
  scope: string;
  kind: string;
  summary: string;
  timestamp_ms: number;
}

/**
 * Bring-Your-Own-Context / Memory adapter for Node/TS hosts (Supermemory, Mem0, Zep, RAG).
 */
export interface CoagentContextAdapter {
  onEvent(event: ContextEvent): void | Promise<void>;
  getContext(params: {
    roomId: string;
    actorId: string;
    scope: string;
    intent: string;
  }): string | null | undefined | Promise<string | null | undefined>;
}

/**
 * Bring-Your-Own-Auth adapter evaluated on every `join_room` command (JWT, RBAC, etc.).
 * Return `false` or throw an Error to reject the join with `unauthorized`.
 */
export interface CoagentAuthAdapter {
  verify(params: {
    roomId: string;
    actorId: string;
    kind: 'human' | 'agent';
    token?: string;
  }): boolean | void | Promise<boolean | void>;
}

export interface AttachCoagentOptions {
  /** Upgrade path to intercept. Default `'/ws'`. All other upgrade paths are left untouched. */
  path?: string;
  postgresUrl?: string;
  redisUrl?: string;
  dataDir?: string;
  token?: string;
  maxAgentActions?: number;
  /**
   * Optional host-level upgrade auth hook. Returning `false` (or throwing)
   * rejects the upgrade with `401 Unauthorized` without upgrading.
   */
  auth?: (req: IncomingMessage) => boolean | Promise<boolean>;
  /** Optional pluggable context/memory adapter (Supermemory, Mem0, custom RAG). */
  contextAdapter?: CoagentContextAdapter;
  /** Optional pluggable per-room `join_room` auth adapter (JWT, RBAC, etc.). */
  authAdapter?: CoagentAuthAdapter;
  verbose?: boolean;
}

export interface CoagentLocalTransport {
  connect(handlers: {
    onOpen: () => void;
    onMessage: (rawJson: string) => void;
    onClose: () => void;
    onError: (err?: unknown) => void;
  }): void;
  send(rawJson: string): void;
  close(): void;
}

/**
 * Create an in-memory transport bound directly to an in-process `CoagentEngine`.
 * Server-side agents can pass this to `new CoAgentClient({ transport, ... })`
 * to skip localhost WebSockets completely.
 */
export function createLocalTransport(engine: CoagentEngine): CoagentLocalTransport {
  let connId: string | null = null;
  let connected = false;
  let closed = false;
  let chain: Promise<void> = Promise.resolve();
  let pending: string[] = [];
  let activeHandlers: {
    onOpen: () => void;
    onMessage: (rawJson: string) => void;
    onClose: () => void;
    onError: (err?: unknown) => void;
  } | null = null;

  const enqueue = (rawJson: string): void => {
    const id = connId;
    if (!id) return;
    chain = chain
      .then(async () => {
        if (closed) return;
        await engine.handleMessage(id, rawJson);
      })
      .catch((err) => {
        if (!closed) activeHandlers?.onError(err);
      });
  };

  return {
    connect(handlers) {
      closed = false;
      connected = false;
      pending = [];
      activeHandlers = handlers;
      const id = randomUUID();
      connId = id;

      void (async () => {
        try {
          await engine.connect(id, (err, payload) => {
            if (closed) return;
            if (err) {
              handlers.onError(err);
              return;
            }
            handlers.onMessage(payload);
          });
        } catch (err) {
          if (!closed) {
            handlers.onError(err);
            handlers.onClose();
          }
          return;
        }

        if (closed) {
          await engine.disconnect(id).catch(() => undefined);
          return;
        }

        connected = true;
        handlers.onOpen();
        const buffered = pending;
        pending = [];
        for (const msg of buffered) {
          enqueue(msg);
        }
      })();
    },

    send(rawJson: string) {
      if (closed) return;
      if (!connected) {
        pending.push(rawJson);
        return;
      }
      enqueue(rawJson);
    },

    close() {
      if (closed) return;
      closed = true;
      connected = false;
      pending = [];
      const id = connId;
      connId = null;
      const handlers = activeHandlers;
      activeHandlers = null;
      if (id) {
        chain = chain
          .catch(() => undefined)
          .then(() => engine.disconnect(id))
          .catch(() => undefined);
      }
      handlers?.onClose();
    },
  };
}

export interface CoagentAttachment {
  engine: CoagentEngine;
  wss: WebSocketServer;
  path: string;
  createTransport(): CoagentLocalTransport;
  health(): CoagentHealth;
  close(): Promise<void>;
}

export interface CreateCoagentServerOptions {
  port?: number;
  /** WS upgrade path. Default `'/ws'`. */
  path?: string;
  postgresUrl?: string;
  redisUrl?: string;
  dataDir?: string;
  token?: string;
  maxAgentActions?: number;
  auth?: (req: IncomingMessage) => boolean | Promise<boolean>;
  contextAdapter?: CoagentContextAdapter;
  authAdapter?: CoagentAuthAdapter;
  verbose?: boolean;
}

export interface CoagentServer {
  app: Express;
  server: HttpServer;
  url: string;
  wsUrl: string;
  attachment: CoagentAttachment;
  stop(): Promise<void>;
}

const DEFAULT_PORT = 8787;

function nonEmpty(value: string | undefined): string | undefined {
  return value !== undefined && value !== '' ? value : undefined;
}

function parseMaxAgentActions(value: string | undefined): number | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const parsed = Number.parseInt(value, 10);
  return Number.isNaN(parsed) ? undefined : parsed;
}

function rawDataToString(data: RawData): string {
  if (typeof data === 'string') return data;
  if (Buffer.isBuffer(data)) return data.toString('utf8');
  if (data instanceof ArrayBuffer) return Buffer.from(data).toString('utf8');
  return Buffer.concat(data).toString('utf8');
}

interface ActiveConnection {
  ws: WebSocket;
  connId: string;
  disconnect(): Promise<void>;
}

/**
 * Attach an in-process `@coagent/native` engine to an existing HTTP server.
 * Drop-in: the host keeps owning the server (and can run other upgrade
 * endpoints on other paths); this only intercepts upgrades to `path`.
 */
export async function attachCoagent(
  server: HttpServer,
  options: AttachCoagentOptions = {},
): Promise<CoagentAttachment> {
  const verbose = options.verbose ?? false;
  const log = (...args: unknown[]): void => {
    if (verbose) console.error('[coagent]', ...args);
  };

  const attachPath = options.path ?? '/ws';

  const config: CoagentConfig = {};
  const postgresUrl =
    nonEmpty(options.postgresUrl) ??
    nonEmpty(process.env.POSTGRES_URL) ??
    nonEmpty(process.env.DATABASE_URL);
  if (postgresUrl !== undefined) config.postgresUrl = postgresUrl;
  const redisUrl = nonEmpty(options.redisUrl) ?? nonEmpty(process.env.REDIS_URL);
  if (redisUrl !== undefined) config.redisUrl = redisUrl;
  const dataDir = nonEmpty(options.dataDir) ?? nonEmpty(process.env.COAGENT_DATA_DIR);
  if (dataDir !== undefined) config.dataDir = dataDir;
  const token = nonEmpty(options.token) ?? nonEmpty(process.env.COAGENT_TOKEN);
  if (token !== undefined) config.token = token;
  const maxAgentActions =
    options.maxAgentActions ?? parseMaxAgentActions(process.env.COAGENT_MAX_AGENT_ACTIONS);
  if (maxAgentActions !== undefined) config.maxAgentActions = maxAgentActions;

  // Create the engine before touching the server so a storage failure
  // leaves the host server completely untouched.
  const engine = await CoagentEngine.create(config);

  if (options.contextAdapter) {
    const adapter = options.contextAdapter;
    await engine.setContextAdapter((err, raw) => {
      if (err) return;
      void (async () => {
        const req = JSON.parse(raw) as {
          reqId: string;
          kind: string;
          payload: Record<string, unknown>;
        };
        try {
          if (req.kind === 'context.onEvent') {
            await adapter.onEvent(req.payload as unknown as ContextEvent);
            await engine.resolveAdapterCall(req.reqId, true, undefined);
          } else if (req.kind === 'context.getContext') {
            const result = await adapter.getContext(
              req.payload as {
                roomId: string;
                actorId: string;
                scope: string;
                intent: string;
              },
            );
            await engine.resolveAdapterCall(req.reqId, true, result ?? undefined);
          } else {
            await engine.resolveAdapterCall(req.reqId, false, `unknown context op: ${req.kind}`);
          }
        } catch (e) {
          const msg = e instanceof Error ? e.message : String(e);
          await engine.resolveAdapterCall(req.reqId, false, msg).catch(() => undefined);
        }
      })();
    });
  }

  if (options.authAdapter) {
    const adapter = options.authAdapter;
    await engine.setAuthAdapter((err, raw) => {
      if (err) return;
      void (async () => {
        const req = JSON.parse(raw) as {
          reqId: string;
          kind: string;
          payload: {
            roomId: string;
            actorId: string;
            kind: 'human' | 'agent';
            token?: string | null;
          };
        };
        try {
          const params: {
            roomId: string;
            actorId: string;
            kind: 'human' | 'agent';
            token?: string;
          } = {
            roomId: req.payload.roomId,
            actorId: req.payload.actorId,
            kind: req.payload.kind,
          };
          if (typeof req.payload.token === 'string') {
            params.token = req.payload.token;
          }
          const allowed = await adapter.verify(params);
          if (allowed === false) {
            await engine.resolveAdapterCall(req.reqId, false, 'unauthorized');
          } else {
            await engine.resolveAdapterCall(req.reqId, true, undefined);
          }
        } catch (e) {
          const msg = e instanceof Error ? e.message : String(e);
          await engine.resolveAdapterCall(req.reqId, false, msg).catch(() => undefined);
        }
      })();
    });
  }

  const wss = new WebSocketServer({ noServer: true });
  wss.on('error', (err) => log('wss error', err.message));

  const active = new Set<ActiveConnection>();
  let closed = false;

  function rejectUnauthorized(socket: Duplex): void {
    try {
      socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n', () => {
        try {
          socket.destroy();
        } catch {
          // already gone
        }
      });
    } catch {
      try {
        socket.destroy();
      } catch {
        // already gone
      }
    }
  }

  function setupConnection(ws: WebSocket): void {
    const connId = randomUUID();
    let disconnected = false;
    let ready = false;
    const pending: string[] = [];
    let chain: Promise<void> = Promise.resolve();

    const enqueue = (text: string): void => {
      chain = chain
        .then(async () => {
          if (disconnected) return;
          await engine.handleMessage(connId, text);
        })
        .catch((err: unknown) => {
          log('handleMessage failed', err instanceof Error ? err.message : String(err));
        });
    };

    const record: ActiveConnection = {
      ws,
      connId,
      disconnect: async (): Promise<void> => {
        if (disconnected) return;
        disconnected = true;
        active.delete(record);
        try {
          await engine.disconnect(connId);
        } catch (err) {
          log('disconnect failed', err instanceof Error ? err.message : String(err));
        }
      },
    };
    active.add(record);

    // Handlers are attached synchronously, before `engine.connect`
    // resolves: anything arriving in the meantime is buffered in order.
    ws.on('message', (data: RawData) => {
      const text = rawDataToString(data);
      if (!ready) {
        pending.push(text);
        return;
      }
      enqueue(text);
    });
    ws.once('close', () => {
      void record.disconnect();
    });
    ws.once('error', (err) => {
      log('client ws error', err.message);
      void record.disconnect();
    });

    void (async () => {
      try {
        await engine.connect(connId, (err, payload) => {
          if (err) {
            log('engine callback error', err.message);
            return;
          }
          if (ws.readyState === WebSocket.OPEN) {
            try {
              ws.send(payload);
            } catch {
              // socket going away
            }
          }
        });
      } catch (err) {
        log('engine.connect failed', err instanceof Error ? err.message : String(err));
        pending.length = 0;
        disconnected = true;
        active.delete(record);
        try {
          ws.close();
        } catch {
          // already gone
        }
        return;
      }

      if (disconnected) {
        // The socket closed while `connect()` was in flight; the earlier
        // `disconnect()` was a no-op in the engine (nothing registered
        // yet), so clean the registration up now.
        pending.length = 0;
        try {
          await engine.disconnect(connId);
        } catch {
          // already gone
        }
        return;
      }

      ready = true;
      for (const text of pending.splice(0)) {
        enqueue(text);
      }
      log(`connection ${connId} ready`);
    })();
  }

  const onUpgrade = (request: IncomingMessage, socket: Duplex, head: Buffer): void => {
    let pathname: string;
    try {
      pathname = new URL(request.url ?? '', 'http://127.0.0.1').pathname;
    } catch {
      return;
    }
    // Not ours: leave the socket untouched for the host's other endpoints.
    if (pathname !== attachPath) return;

    if (closed) {
      try {
        socket.destroy();
      } catch {
        // already gone
      }
      return;
    }

    void (async () => {
      if (options.auth) {
        let allowed: boolean;
        try {
          allowed = await options.auth(request);
        } catch (err) {
          log('auth hook threw', err instanceof Error ? err.message : String(err));
          allowed = false;
        }
        if (!allowed) {
          rejectUnauthorized(socket);
          return;
        }
      }

      if (closed || socket.destroyed) {
        try {
          socket.destroy();
        } catch {
          // already gone
        }
        return;
      }

      wss.handleUpgrade(request, socket, head, (ws) => {
        setupConnection(ws);
      });
    })().catch((err: unknown) => {
      log('upgrade failed', err instanceof Error ? err.message : String(err));
      try {
        socket.destroy();
      } catch {
        // already gone
      }
    });
  };

  server.on('upgrade', onUpgrade);
  log(`attached at ${attachPath}`);

  let closePromise: Promise<void> | null = null;
  function close(): Promise<void> {
    if (closePromise) return closePromise;
    closed = true;
    closePromise = (async () => {
      server.removeListener('upgrade', onUpgrade);

      const connections = [...active];
      await Promise.allSettled(connections.map((conn) => conn.disconnect()));

      for (const conn of connections) {
        try {
          if (conn.ws.readyState !== WebSocket.CLOSED) conn.ws.terminate();
        } catch {
          // already gone
        }
      }
      for (const client of [...wss.clients]) {
        try {
          client.terminate();
        } catch {
          // already gone
        }
      }

      await new Promise<void>((resolve) => {
        let settled = false;
        const done = (): void => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          resolve();
        };
        const timer = setTimeout(done, 2000);
        try {
          wss.close(() => done());
        } catch {
          done();
        }
      });

      await engine.shutdown();
    })();
    return closePromise;
  }

  return {
    engine,
    wss,
    path: attachPath,
    createTransport: () => createLocalTransport(engine),
    health: () => engine.health(),
    close,
  };
}

export async function createCoagentServer(
  opts: CreateCoagentServerOptions = {},
): Promise<CoagentServer> {
  const verbose = opts.verbose ?? false;
  const log = (...args: unknown[]): void => {
    if (verbose) console.error('[coagent]', ...args);
  };

  const app = express();
  app.use(express.json({ limit: '1mb' }));

  let attachment: CoagentAttachment | undefined;

  app.get('/health', (_req, res) => {
    if (!attachment) {
      res.status(503).json({ status: 'error', mode: 'embedded' });
      return;
    }
    res.json({ status: 'ok', mode: 'embedded', engine: attachment.health() });
  });

  app.get('/api/info', (_req, res) => {
    res.json({ name: '@coagent/server', version: '0.1.0', mode: 'embedded' });
  });

  const requestedPort = opts.port ?? DEFAULT_PORT;
  const server: HttpServer = await new Promise<HttpServer>((resolve, reject) => {
    const srv = app.listen(requestedPort, '127.0.0.1', () => {
      srv.removeListener('error', onError);
      resolve(srv);
    });
    const onError = (err: Error): void => reject(err);
    srv.once('error', onError);
  });

  const boundAddress = server.address();
  const actualPort =
    typeof boundAddress === 'object' && boundAddress !== null
      ? boundAddress.port
      : requestedPort;
  const url = `http://127.0.0.1:${actualPort}`;
  const wsUrl = `ws://127.0.0.1:${actualPort}/ws`;

  try {
    const attachOptions: AttachCoagentOptions = {
      path: opts.path ?? '/ws',
      verbose,
    };
    if (opts.postgresUrl !== undefined) attachOptions.postgresUrl = opts.postgresUrl;
    if (opts.redisUrl !== undefined) attachOptions.redisUrl = opts.redisUrl;
    if (opts.dataDir !== undefined) attachOptions.dataDir = opts.dataDir;
    if (opts.token !== undefined) attachOptions.token = opts.token;
    if (opts.maxAgentActions !== undefined) attachOptions.maxAgentActions = opts.maxAgentActions;
    if (opts.auth !== undefined) attachOptions.auth = opts.auth;
    if (opts.contextAdapter !== undefined) attachOptions.contextAdapter = opts.contextAdapter;
    if (opts.authAdapter !== undefined) attachOptions.authAdapter = opts.authAdapter;
    attachment = await attachCoagent(server, attachOptions);
  } catch (err) {
    await new Promise<void>((resolve) => {
      server.close(() => resolve());
      const srv = server as HttpServer & {
        closeIdleConnections?: () => void;
        closeAllConnections?: () => void;
      };
      srv.closeIdleConnections?.();
      srv.closeAllConnections?.();
    });
    throw err;
  }

  const att = attachment;

  let stopPromise: Promise<void> | null = null;
  function stop(): Promise<void> {
    if (stopPromise) return stopPromise;
    stopPromise = (async () => {
      await att.close();
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
        const srv = server as HttpServer & {
          closeIdleConnections?: () => void;
          closeAllConnections?: () => void;
        };
        srv.closeIdleConnections?.();
        srv.closeAllConnections?.();
      });
    })();
    return stopPromise;
  }

  log(`ready url=${url} ws=${wsUrl}`);

  return {
    app,
    server,
    url,
    wsUrl,
    attachment: att,
    stop,
  };
}
