// Smoke test for @coagent/native: exercises the in-process engine exactly
// like two WebSocket clients would — create, connect, join, snapshot,
// cross-client broadcast, protocol errors, disconnect, shutdown — with no
// server, child process, or port involved. Run with:
//   node --test crates/coagent-node/test/native.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CoagentEngine } from '@coagent/native';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function joinRoom(roomId, actorId, name, kind = 'human') {
  return JSON.stringify({ type: 'join_room', room_id: roomId, actor_id: actorId, name, kind });
}

/** Collects messages for one connection, with a polling `waitFor`. */
function collector() {
  const msgs = [];
  const errors = [];
  return {
    msgs,
    errors,
    onMessage(err, payload) {
      if (err) {
        errors.push(err instanceof Error ? err : new Error(String(err)));
        return;
      }
      msgs.push(JSON.parse(payload));
    },
    async waitFor(predicate, what = 'message', timeoutMs = 5000) {
      const deadline = Date.now() + timeoutMs;
      for (;;) {
        const found = msgs.find(predicate);
        if (found) return found;
        if (errors.length > 0) throw errors[0];
        if (Date.now() > deadline) {
          throw new Error(
            `timed out waiting for ${what}; received ${JSON.stringify(msgs.map((m) => m.type))}`,
          );
        }
        await sleep(10);
      }
    },
  };
}

test('in-process engine: two clients join, sync, broadcast, disconnect', { timeout: 30000 }, async () => {
  const dataDir = await mkdtemp(join(tmpdir(), 'coagent-native-'));
  let engine;
  try {
    engine = await CoagentEngine.create({ dataDir });
    assert.deepEqual(engine.health(), {
      status: 'ok',
      engine: 'coagent-native',
      storage: 'file',
    });

    const alice = collector();
    const bob = collector();
    await engine.connect('conn-alice', alice.onMessage);
    await engine.connect('conn-bob', bob.onMessage);

    // Bob is live before joining: ping -> pong, anything else -> not_joined,
    // garbage -> invalid_json.
    await engine.handleMessage('conn-bob', JSON.stringify({ type: 'ping' }));
    assert.equal((await bob.waitFor((m) => m.type === 'pong', 'pong')).type, 'pong');

    await engine.handleMessage('conn-bob', JSON.stringify({ type: 'request_sync' }));
    const notJoined = await bob.waitFor(
      (m) => m.type === 'error' && m.code === 'not_joined',
      'not_joined error',
    );
    assert.match(notJoined.message, /join_room/);

    await engine.handleMessage('conn-bob', 'this is not json');
    await bob.waitFor((m) => m.type === 'error' && m.code === 'invalid_json', 'invalid_json error');

    // Alice joins first and gets a room snapshot.
    await engine.handleMessage('conn-alice', joinRoom('room-a', 'alice', 'Alice'));
    const aliceSnap = await alice.waitFor((m) => m.type === 'room_snapshot', 'alice snapshot');
    assert.equal(aliceSnap.room_id, 'room-a');
    assert.ok(Array.isArray(aliceSnap.participants));

    // Bob joins the same room: his own snapshot, and Alice sees him arrive.
    await engine.handleMessage('conn-bob', joinRoom('room-a', 'bob', 'Bob', 'agent'));
    const bobSnap = await bob.waitFor((m) => m.type === 'room_snapshot', 'bob snapshot');
    assert.equal(bobSnap.room_id, 'room-a');
    assert.ok(bobSnap.participants.some((p) => p.actor_id === 'bob'));

    const joined = await alice.waitFor(
      (m) => m.type === 'participant_joined' && m.participant?.actor_id === 'bob',
      'participant_joined for bob',
    );
    assert.equal(joined.participant.name, 'Bob');

    // Cross-client broadcast: Alice moves focus, Bob receives presence.
    await engine.handleMessage(
      'conn-alice',
      JSON.stringify({ type: 'update_focus', scope: 'canvas/hero', cursor: { x: 12, y: 34 } }),
    );
    const presence = await bob.waitFor(
      (m) => m.type === 'presence_updated' && m.actor_id === 'alice',
      'presence_updated from alice',
    );
    assert.equal(presence.focus, 'canvas/hero');

    // Disconnect without leave: Bob's leases/presence are cleaned up and
    // Alice is told he left.
    await engine.disconnect('conn-bob');
    await alice.waitFor(
      (m) => m.type === 'participant_left' && m.actor_id === 'bob',
      'participant_left for bob',
    );

    // Alice leaves explicitly; afterwards she is unjoined again (ping works).
    await engine.handleMessage('conn-alice', JSON.stringify({ type: 'leave_room' }));
    await sleep(50);
    await engine.handleMessage('conn-alice', JSON.stringify({ type: 'ping' }));
    await alice.waitFor((m) => m.type === 'pong', 'pong after leave');
  } finally {
    if (engine) await engine.shutdown();
    await rm(dataDir, { recursive: true, force: true });
  }
});

test('unreachable Postgres rejects with a clean Error (no panic, no URL echo)', { timeout: 30000 }, async () => {
  await assert.rejects(
    () =>
      CoagentEngine.create({
        postgresUrl: 'postgres://user:secret@127.0.0.1:1/coagent',
        dataDir: join(tmpdir(), 'coagent-native-never-created'),
      }),
    (err) => {
      assert.ok(err instanceof Error);
      assert.match(err.message, /postgres/i);
      assert.ok(!err.message.includes('127.0.0.1'), 'error must not echo the connection URL');
      assert.ok(!err.message.includes('secret'), 'error must not echo credentials');
      return true;
    },
  );
});
