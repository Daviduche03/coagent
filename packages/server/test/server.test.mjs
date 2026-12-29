// Tests for `@coagent/server`: `attachCoagent` as a drop-in on a plain
// host `http.Server`, and the standalone `createCoagentServer`.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket, { WebSocketServer } from 'ws';
import { attachCoagent, createCoagentServer } from '../dist/index.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function joinRoom(roomId, actorId, name, kind = 'human') {
  return { type: 'join_room', room_id: roomId, actor_id: actorId, name, kind };
}

/** A ws client that records every message and can poll for predicates. */
function makeClient(url, options) {
  const ws = new WebSocket(url, options);
  const client = {
    ws,
    msgs: [],
    errors: [],
    closed: false,
    closePromise: new Promise((resolve) => ws.once('close', () => resolve())),
    send(obj) {
      ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj));
    },
    async waitOpen(timeoutMs = 5000) {
      if (ws.readyState === WebSocket.OPEN) return;
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('timed out waiting for ws open')), timeoutMs);
        ws.once('open', () => {
          clearTimeout(timer);
          resolve();
        });
        ws.once('error', (err) => {
          clearTimeout(timer);
          reject(err);
        });
      });
    },
    async waitFor(predicate, what = 'message', timeoutMs = 5000) {
      const deadline = Date.now() + timeoutMs;
      for (;;) {
        const found = client.msgs.find(predicate);
        if (found) return found;
        if (client.errors.length > 0) throw client.errors[0];
        if (client.closed) {
          throw new Error(
            `socket closed waiting for ${what}; received ${JSON.stringify(client.msgs.map((m) => m.type))}`,
          );
        }
        if (Date.now() > deadline) {
          throw new Error(
            `timed out waiting for ${what}; received ${JSON.stringify(client.msgs.map((m) => m.type))}`,
          );
        }
        await sleep(10);
      }
    },
    close() {
      try {
        ws.close();
      } catch {
        // already gone
      }
    },
    terminate() {
      try {
        ws.terminate();
      } catch {
        // already gone
      }
    },
  };
  ws.on('message', (data) => {
    const text = data.toString();
    try {
      client.msgs.push(JSON.parse(text));
    } catch {
      client.msgs.push(text);
    }
  });
  ws.on('error', (err) => {
    client.errors.push(err);
  });
  ws.once('close', () => {
    client.closed = true;
  });
  return client;
}

async function listen(server) {
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  return server.address().port;
}

async function closeHttpServer(server) {
  if (!server.listening) return;
  await new Promise((resolve) => {
    server.close(() => resolve());
    server.closeIdleConnections?.();
    server.closeAllConnections?.();
  });
}

test('attachCoagent drop-in: join, snapshot, broadcast, other upgrade paths, clean close', { timeout: 30000 }, async () => {
  const dataDir = await mkdtemp(join(tmpdir(), 'coagent-attach-'));
  const server = http.createServer((_req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('host-ok');
  });

  // The host's own WebSocket endpoint on /other, registered BEFORE
  // attachCoagent: attach must leave non-matching upgrades untouched.
  const otherWss = new WebSocketServer({ noServer: true });
  server.on('upgrade', (request, socket, head) => {
    let pathname;
    try {
      pathname = new URL(request.url ?? '', 'http://127.0.0.1').pathname;
    } catch {
      return;
    }
    if (pathname !== '/other') return;
    otherWss.handleUpgrade(request, socket, head, (ws) => {
      ws.on('message', (data) => ws.send(`echo:${data.toString()}`));
    });
  });

  const baselineListeners = server.listeners('upgrade').length;
  let attachment;
  const clients = [];
  try {
    const port = await listen(server);

    // The host's plain HTTP handling still works.
    const hostRes = await fetch(`http://127.0.0.1:${port}/`);
    assert.equal(hostRes.status, 200);
    assert.equal(await hostRes.text(), 'host-ok');

    attachment = await attachCoagent(server, { dataDir });
    assert.equal(server.listeners('upgrade').length, baselineListeners + 1);
    assert.equal(attachment.path, '/ws');
    assert.deepEqual(attachment.health(), {
      status: 'ok',
      engine: 'coagent-native',
      storage: 'file',
    });
    assert.ok(attachment.engine);
    assert.ok(attachment.wss instanceof WebSocketServer);

    const base = `ws://127.0.0.1:${port}`;

    // Pre-join protocol: ping -> pong, anything else -> not_joined. Both
    // messages are sent back-to-back on open; per-connection ordering must
    // be preserved by the server-side queue.
    const carol = makeClient(`${base}/ws`);
    clients.push(carol);
    carol.ws.once('open', () => {
      carol.send({ type: 'ping' });
      carol.send({ type: 'request_sync' });
    });
    await carol.waitFor((m) => m.type === 'pong', 'pong for ping before join');
    const notJoined = await carol.waitFor(
      (m) => m.type === 'error' && m.code === 'not_joined',
      'not_joined error',
    );
    assert.match(notJoined.message, /join_room/);

    // Alice joins and gets a room snapshot.
    const alice = makeClient(`${base}/ws`);
    clients.push(alice);
    alice.ws.once('open', () => alice.send(joinRoom('room-a', 'alice', 'Alice')));
    const aliceSnap = await alice.waitFor((m) => m.type === 'room_snapshot', 'alice snapshot');
    assert.equal(aliceSnap.room_id, 'room-a');
    assert.ok(Array.isArray(aliceSnap.participants));
    assert.ok(aliceSnap.participants.some((p) => p.actor_id === 'alice'));

    // Bob joins the same room: his own snapshot, Alice sees him arrive.
    const bob = makeClient(`${base}/ws`);
    clients.push(bob);
    bob.ws.once('open', () => bob.send(joinRoom('room-a', 'bob', 'Bob', 'agent')));
    const bobSnap = await bob.waitFor((m) => m.type === 'room_snapshot', 'bob snapshot');
    assert.equal(bobSnap.room_id, 'room-a');
    assert.ok(bobSnap.participants.some((p) => p.actor_id === 'bob'));
    const joined = await alice.waitFor(
      (m) => m.type === 'participant_joined' && m.participant?.actor_id === 'bob',
      'participant_joined for bob',
    );
    assert.equal(joined.participant.name, 'Bob');

    // Cross-client broadcast: Alice moves focus, Bob receives presence.
    alice.send({ type: 'update_focus', scope: 'canvas/hero', cursor: { x: 12, y: 34 } });
    const presence = await bob.waitFor(
      (m) => m.type === 'presence_updated' && m.actor_id === 'alice',
      'presence_updated from alice',
    );
    assert.equal(presence.focus, 'canvas/hero');

    // Non-matching upgrade path: the host's own /other endpoint still works.
    const other = makeClient(`${base}/other`);
    clients.push(other);
    await other.waitOpen();
    const echo = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timed out waiting for echo')), 5000);
      other.ws.once('message', (data) => {
        clearTimeout(timer);
        resolve(data.toString());
      });
    });
    other.ws.send('hello-other');
    assert.equal(await echo, 'echo:hello-other');

    // Clean close: upgrade listener removed, sockets closed, engine shut
    // down, and a second close() is a no-op.
    await attachment.close();
    {
      const deadline = Date.now() + 5000;
      while (!alice.closed && Date.now() < deadline) await sleep(10);
      assert.equal(alice.closed, true, 'alice socket was not closed by attachment.close()');
    }
    assert.equal(server.listeners('upgrade').length, baselineListeners);
    await attachment.close();
  } finally {
    for (const client of clients) client.terminate();
    if (attachment) await attachment.close().catch(() => undefined);
    try {
      otherWss.close();
    } catch {
      // already closed
    }
    await closeHttpServer(server);
    await rm(dataDir, { recursive: true, force: true });
  }
});

test('attachCoagent auth hook: valid requests upgrade, rejected/thrown get 401', { timeout: 30000 }, async () => {
  const dataDir = await mkdtemp(join(tmpdir(), 'coagent-auth-'));
  const server = http.createServer((_req, res) => res.end('ok'));
  let attachment;
  const clients = [];
  try {
    const port = await listen(server);
    attachment = await attachCoagent(server, {
      path: '/coagent',
      dataDir,
      auth: async (req) => {
        const value = req.headers['x-auth'];
        if (value === 'throw') throw new Error('auth boom');
        return value === 'letmein';
      },
    });
    assert.equal(attachment.path, '/coagent');
    const url = `ws://127.0.0.1:${port}/coagent`;

    // Valid auth: upgrades and joins normally.
    const carol = makeClient(url, { headers: { 'x-auth': 'letmein' } });
    clients.push(carol);
    carol.ws.once('open', () => carol.send(joinRoom('auth-room', 'carol', 'Carol')));
    const snap = await carol.waitFor((m) => m.type === 'room_snapshot', 'snapshot for authed client');
    assert.equal(snap.room_id, 'auth-room');

    const statusFor = (headers) =>
      new Promise((resolve, reject) => {
        const ws = new WebSocket(url, { headers });
        const timer = setTimeout(() => {
          ws.terminate();
          reject(new Error('timed out waiting for handshake response'));
        }, 5000);
        ws.once('unexpected-response', (_req, res) => {
          clearTimeout(timer);
          resolve(res.statusCode);
          try {
            ws.terminate();
          } catch {
            // already gone
          }
        });
        ws.once('open', () => {
          clearTimeout(timer);
          ws.terminate();
          reject(new Error('expected handshake rejection, but the socket opened'));
        });
        ws.on('error', () => {
          // 'unexpected-response' carries the assertion; swallow the rest.
        });
      });

    assert.equal(await statusFor(undefined), 401);
    assert.equal(await statusFor({ 'x-auth': 'nope' }), 401);
    assert.equal(await statusFor({ 'x-auth': 'throw' }), 401);
  } finally {
    for (const client of clients) client.terminate();
    if (attachment) await attachment.close().catch(() => undefined);
    await closeHttpServer(server);
    await rm(dataDir, { recursive: true, force: true });
  }
});

test('createCoagentServer: /health, /api/info, ws join_room -> room_snapshot, clean stop', { timeout: 30000 }, async () => {
  const dataDir = await mkdtemp(join(tmpdir(), 'coagent-server-'));
  const handle = await createCoagentServer({ port: 0, dataDir });
  const clients = [];
  try {
    assert.match(handle.url, /^http:\/\/127\.0\.0\.1:\d+$/);
    assert.equal(handle.wsUrl, `${handle.url.replace('http://', 'ws://')}/ws`);
    assert.equal(handle.attachment.path, '/ws');

    const healthRes = await fetch(`${handle.url}/health`);
    assert.equal(healthRes.status, 200);
    assert.deepEqual(await healthRes.json(), {
      status: 'ok',
      mode: 'embedded',
      engine: { status: 'ok', engine: 'coagent-native', storage: 'file' },
    });

    const infoRes = await fetch(`${handle.url}/api/info`);
    assert.equal(infoRes.status, 200);
    assert.deepEqual(await infoRes.json(), {
      name: '@coagent/server',
      version: '0.1.0',
      mode: 'embedded',
    });

    const client = makeClient(handle.wsUrl);
    clients.push(client);
    client.ws.once('open', () => client.send(joinRoom('server-test', 't1', 'T')));
    const snap = await client.waitFor((m) => m.type === 'room_snapshot', 'room_snapshot');
    assert.equal(snap.room_id, 'server-test');
  } finally {
    for (const client of clients) client.terminate();
    await handle.stop();
    await rm(dataDir, { recursive: true, force: true });
  }

  // After stop() the server no longer accepts requests, and stop() is
  // idempotent.
  await assert.rejects(fetch(`${handle.url}/health`));
  await handle.stop();
});

test('createLocalTransport: in-memory agent talks directly to engine and broadcasts to WS client', { timeout: 30000 }, async () => {
  const dataDir = await mkdtemp(join(tmpdir(), 'coagent-local-'));
  const handle = await createCoagentServer({ port: 0, dataDir });
  const clients = [];
  const transport = handle.attachment.createTransport();
  try {
    // 1. Browser connects over WebSocket
    const browser = makeClient(handle.wsUrl);
    clients.push(browser);
    browser.ws.once('open', () => browser.send(joinRoom('local-room', 'human-1', 'Human')));
    await browser.waitFor((m) => m.type === 'room_snapshot', 'browser room_snapshot');

    // 2. Server-side agent connects in memory (zero WebSocket)
    const received = [];
    await new Promise((resolve, reject) => {
      transport.connect({
        onOpen: () => {
          transport.send(JSON.stringify(joinRoom('local-room', 'agent-1', 'Agent', 'agent')));
        },
        onMessage: (raw) => {
          const msg = JSON.parse(raw);
          received.push(msg);
          if (msg.type === 'room_snapshot') resolve();
        },
        onClose: () => {},
        onError: (err) => reject(err),
      });
    });

    // 3. Browser sees the in-memory agent join
    const joined = await browser.waitFor(
      (m) => m.type === 'participant_joined' && m.participant?.actor_id === 'agent-1',
      'browser sees in-memory agent join',
    );
    assert.equal(joined.participant.kind, 'agent');

    // 4. In-memory agent proposes a patch; browser receives state_updated live
    transport.send(
      JSON.stringify({
        type: 'propose_patch',
        scope: 'tables/budget',
        intent: 'Update B2',
        base_version: 0,
        mode: 'direct',
        ops: [{ op: 'set', path: 'tables/budget/B2', value: 42 }],
      }),
    );

    const updated = await browser.waitFor(
      (m) => m.type === 'state_updated' && m.patch?.actor_id === 'agent-1',
      'browser receives state_updated from in-memory agent',
    );
    assert.equal(updated.patch.ops[0].value, 42);
  } finally {
    transport.close();
    for (const client of clients) client.terminate();
    await handle.stop();
    await rm(dataDir, { recursive: true, force: true });
  }
});

test('pluggable JS authAdapter and contextAdapter work end-to-end', async () => {
  const dataDir = await mkdtemp(join(tmpdir(), 'coagent-adapters-'));
  const events = [];
  const handle = await createCoagentServer({
    port: 0,
    dataDir,
    authAdapter: {
      async verify({ actorId, token }) {
        return token === `ok:${actorId}`;
      },
    },
    contextAdapter: {
      async onEvent(event) {
        events.push(event);
      },
      async getContext({ scope, intent }) {
        return `memory(${scope}): ${intent} [events=${events.length}]`;
      },
    },
  });

  const clients = [];
  try {
    // 1. Bad token is rejected by JS authAdapter
    const bad = makeClient(handle.wsUrl);
    clients.push(bad);
    bad.ws.once('open', () =>
      bad.send({ ...joinRoom('adapt-room', 'eve', 'Eve', 'agent'), token: 'wrong' }),
    );
    const errMsg = await bad.waitFor((m) => m.type === 'error', 'unauthorized error');
    assert.equal(errMsg.code, 'unauthorized');

    // 2. Valid token joins, commits a patch (triggering onEvent), and queries getContext
    const good = makeClient(handle.wsUrl);
    clients.push(good);
    good.ws.once('open', () =>
      good.send({ ...joinRoom('adapt-room', 'bot-1', 'Bot 1', 'agent'), token: 'ok:bot-1' }),
    );
    await good.waitFor((m) => m.type === 'room_snapshot', 'valid token joins');

    good.send({
      type: 'propose_patch',
      scope: 'nodes/hero',
      intent: 'polish copy',
      base_version: 0,
      mode: 'direct',
      ops: [{ op: 'set', path: 'nodes/hero/text', value: 'Hello' }],
    });
    await good.waitFor((m) => m.type === 'state_updated', 'patch committed');
    assert.ok(events.some((e) => e.kind === 'patch_committed' && e.scope === 'nodes/hero'));

    good.send({
      type: 'request_context',
      scope: 'nodes/hero',
      intent: 'next step',
    });
    const ctx = await good.waitFor((m) => m.type === 'context_result', 'context_result');
    assert.match(ctx.context, /^memory\(nodes\/hero\): next step \[events=\d+\]$/);
  } finally {
    for (const client of clients) client.terminate();
    await handle.stop();
    await rm(dataDir, { recursive: true, force: true });
  }
});
