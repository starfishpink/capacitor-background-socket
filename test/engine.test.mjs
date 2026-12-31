import test from 'node:test';
import assert from 'node:assert/strict';
import { SocketEngine, DEFAULT_RECONNECT } from '../dist/engine.js';
import { WebBackgroundSocket } from '../dist/web.js';

class FakeSocket {
  constructor(url, protocols, log) {
    this.url = url;
    this.protocols = protocols;
    this.readyState = 0;
    this.sent = [];
    this.onopen = null;
    this.onmessage = null;
    this.onerror = null;
    this.onclose = null;
    this.failSend = false;
    log.push(this);
  }
  send(data) {
    if (this.readyState !== 1 || this.failSend) throw new Error('socket is not open');
    this.sent.push(data);
  }
  close(code = 1000, reason = '') {
    this.readyState = 3;
    this.onclose?.({ code, reason, wasClean: true });
  }
  // test helpers
  open() {
    this.readyState = 1;
    this.onopen?.({});
  }
  receive(data) {
    this.onmessage?.({ data });
  }
  error() {
    this.onerror?.({});
  }
  drop(code = 1006, reason = 'network lost') {
    this.readyState = 3;
    this.onclose?.({ code, reason, wasClean: false });
  }
  serverClose() {
    this.readyState = 3;
    this.onclose?.({ code: 1001, reason: 'going away', wasClean: true });
  }
}

function harness(options = {}, deps = {}) {
  const sockets = [];
  const events = [];
  let clock = 1_000_000;
  let nextTimer = 0;
  const timers = new Map();
  const random = deps.random ?? (() => 0.5);
  const engine = new SocketEngine(
    { url: 'wss://example.test/ws', ...options },
    (event) => events.push(event),
    {
      createWebSocket: deps.createWebSocket ?? ((url, protocols) => new FakeSocket(url, protocols, sockets)),
      now: () => clock,
      random: () => random(),
      setTimeout: (handler, ms) => {
        const id = ++nextTimer;
        timers.set(id, { at: clock + ms, handler });
        return id;
      },
      clearTimeout: (id) => {
        timers.delete(id);
      },
    },
  );
  const advance = (ms) => {
    const target = clock + ms;
    for (;;) {
      let due = null;
      for (const [id, timer] of timers) {
        if (timer.at <= target && (!due || timer.at < due.timer.at)) due = { id, timer };
      }
      if (!due) break;
      timers.delete(due.id);
      clock = due.timer.at;
      due.timer.handler();
    }
    clock = target;
  };
  const states = () => events.filter((e) => e.type === 'state').map((e) => e.change);
  const messages = () => events.filter((e) => e.type === 'message').map((e) => e.message);
  const errors = () => events.filter((e) => e.type === 'error').map((e) => e.error);
  return { engine, sockets, events, states, messages, errors, advance, timers, now: () => clock };
}

test('connect opens a socket and moves connecting -> open', () => {
  const h = harness();
  h.engine.connect();
  assert.equal(h.sockets.length, 1);
  assert.equal(h.sockets[0].url, 'wss://example.test/ws');
  assert.deepEqual(h.states().map((s) => s.state), ['connecting']);
  h.sockets[0].open();
  assert.deepEqual(h.states().map((s) => s.state), ['connecting', 'open']);
  const status = h.engine.getStatus();
  assert.equal(status.state, 'open');
  assert.equal(status.connectedAt, h.now());
  assert.equal(status.native, false);
  assert.equal(status.attempts, 0);
});

test('connect is a no-op while connecting or open, and passes protocols through', () => {
  const h = harness({ protocols: ['chat', 'v2'] });
  h.engine.connect();
  h.engine.connect();
  h.sockets[0].open();
  h.engine.connect();
  assert.equal(h.sockets.length, 1);
  assert.deepEqual(h.sockets[0].protocols, ['chat', 'v2']);
});

test('messages are emitted with monotonic ids and receive timestamps', () => {
  const h = harness();
  h.engine.connect();
  h.sockets[0].open();
  h.advance(250);
  h.sockets[0].receive('hello');
  h.sockets[0].receive('world');
  assert.deepEqual(h.messages().map((m) => [m.id, m.data, m.receivedAt]), [
    ['m1', 'hello', 1_000_250],
    ['m2', 'world', 1_000_250],
  ]);
});

test('send while open hands the frame to the socket immediately', () => {
  const h = harness();
  h.engine.connect();
  h.sockets[0].open();
  assert.deepEqual(h.engine.send('a'), { sent: true, queued: false, queueSize: 0, dropped: false });
  assert.deepEqual(h.sockets[0].sent, ['a']);
});

test('messages sent while offline are queued FIFO and flushed on open', () => {
  const h = harness();
  h.engine.connect();
  assert.deepEqual(h.engine.send('one'), { sent: false, queued: true, queueSize: 1, dropped: false });
  assert.deepEqual(h.engine.send('two'), { sent: false, queued: true, queueSize: 2, dropped: false });
  assert.equal(h.engine.getStatus().queued, 2);
  h.sockets[0].open();
  assert.deepEqual(h.sockets[0].sent, ['one', 'two']);
  assert.equal(h.engine.getStatus().queued, 0);
  assert.equal(h.engine.send('late', false).sent, true);
  assert.deepEqual(h.sockets[0].sent, ['one', 'two', 'late']);
});

test('queueIfOffline=false rejects instead of queueing', () => {
  const h = harness();
  h.engine.connect();
  assert.deepEqual(h.engine.send('now or never', false), { sent: false, queued: false, queueSize: 0, dropped: false });
  assert.equal(h.engine.getStatus().queued, 0);
});

test('the queue is bounded and drops the oldest frame when full', () => {
  const h = harness({ maxQueueSize: 3 });
  h.engine.connect();
  h.engine.send('1');
  h.engine.send('2');
  h.engine.send('3');
  assert.deepEqual(h.engine.send('4'), { sent: false, queued: true, queueSize: 3, dropped: true });
  h.sockets[0].open();
  assert.deepEqual(h.sockets[0].sent, ['2', '3', '4']);
});

test('maxQueueSize=0 turns offline sends into drops', () => {
  const h = harness({ maxQueueSize: 0 });
  h.engine.connect();
  assert.deepEqual(h.engine.send('x'), { sent: false, queued: false, queueSize: 0, dropped: true });
});

test('a send failure on an open socket falls back to the queue and reports an error', () => {
  const h = harness({ reconnect: { initialDelayMs: 800, jitter: 0 } });
  h.engine.connect();
  h.sockets[0].open();
  h.sockets[0].failSend = true;
  const result = h.engine.send('retry-me');
  assert.deepEqual(result, { sent: false, queued: true, queueSize: 1, dropped: false });
  assert.equal(h.errors()[0].message, 'socket is not open');
  h.sockets[0].failSend = false;
  h.sockets[0].drop();
  h.advance(800);
  assert.equal(h.sockets.length, 2);
  h.sockets[1].open();
  assert.deepEqual(h.sockets[1].sent, ['retry-me']);
});

test('a dropped socket reconnects with exponential backoff, no jitter', () => {
  const h = harness({ reconnect: { initialDelayMs: 1000, multiplier: 2, maxDelayMs: 5000, jitter: 0 } });
  h.engine.connect();
  h.sockets[0].open();
  h.sockets[0].drop(1006, 'network lost');
  assert.equal(h.states().at(-1).state, 'reconnecting');
  assert.equal(h.states().at(-1).reason, 'reconnecting');
  assert.equal(h.states().at(-1).attempt, 1);
  assert.equal(h.states().at(-1).nextRetryMs, 1000);
  assert.equal(h.states().at(-1).detail, 'network lost (code 1006)');
  h.advance(999);
  assert.equal(h.sockets.length, 1);
  h.advance(1);
  assert.equal(h.sockets.length, 2);
  assert.equal(h.states().at(-1).state, 'reconnecting');
  assert.equal(h.states().at(-1).reason, 'retry');
  assert.equal(h.states().at(-1).attempt, 1);
  h.sockets[1].drop();
  assert.equal(h.states().at(-1).nextRetryMs, 2000);
  h.advance(2000);
  h.sockets[2].drop();
  assert.equal(h.states().at(-1).nextRetryMs, 4000);
  h.advance(4000);
  h.sockets[3].drop();
  assert.equal(h.states().at(-1).nextRetryMs, 5000, 'delay is capped at maxDelayMs');
  h.advance(5000);
  h.sockets[4].open();
  assert.equal(h.engine.getStatus().state, 'open');
  assert.equal(h.engine.getStatus().attempts, 0, 'a successful open resets the attempt counter');
  assert.equal(h.states().at(-1).state, 'open');
});

test('jitter scales the delay into [base*(1-jitter), base*(1+jitter)]', () => {
  const low = harness({ reconnect: { jitter: 0.2 } }, { random: () => 0 });
  const high = harness({ reconnect: { jitter: 0.2 } }, { random: () => 1 });
  assert.equal(low.engine.backoffDelay(1), 800);
  assert.equal(high.engine.backoffDelay(1), 1200);
  assert.equal(low.engine.backoffDelay(10), 24000, 'capped at maxDelayMs 30000, scaled by jitter');
  assert.equal(high.engine.backoffDelay(10), 36000);
  assert.equal(DEFAULT_RECONNECT.maxDelayMs, 30000);
});

test('maxAttempts ends the retry cycle with a give-up transition', () => {
  const h = harness({ reconnect: { maxAttempts: 2, initialDelayMs: 100, jitter: 0 } });
  h.engine.connect();
  h.sockets[0].drop();
  h.advance(100);
  assert.equal(h.sockets.length, 2, 'first retry');
  h.sockets[1].drop();
  assert.equal(h.states().at(-1).nextRetryMs, 200, 'second retry waits twice as long');
  h.advance(200);
  assert.equal(h.sockets.length, 3, 'second retry');
  h.sockets[2].drop();
  assert.equal(h.states().at(-1).state, 'closed');
  assert.equal(h.states().at(-1).reason, 'give-up');
  assert.equal(h.states().at(-1).attempt, 2);
  assert.equal(h.states().at(-1).detail, 'network lost (code 1006)');
  h.advance(10_000);
  assert.equal(h.sockets.length, 3, 'no further attempts after giving up');
});

test('reconnect.enabled=false closes after the first drop', () => {
  const h = harness({ reconnect: { enabled: false } });
  h.engine.connect();
  h.sockets[0].open();
  h.sockets[0].serverClose();
  assert.equal(h.states().at(-1).state, 'closed');
  assert.equal(h.states().at(-1).reason, 'closed');
  h.advance(60_000);
  assert.equal(h.sockets.length, 1);
});

test('disconnect closes on purpose and never reconnects, but keeps the queue for the next connect', () => {
  const h = harness();
  h.engine.connect();
  h.sockets[0].open();
  h.engine.send('before-drop');
  h.sockets[0].drop();
  h.engine.send('while-offline');
  h.engine.disconnect();
  const closed = h.sockets[0];
  assert.equal(closed.readyState, 3);
  assert.equal(h.engine.getStatus().state, 'closed');
  assert.equal(h.engine.getStatus().queued, 1);
  assert.equal(h.states().at(-1).state, 'closed');
  assert.equal(h.states().at(-1).reason, 'client');
  assert.equal(h.states().at(-1).attempt, 0);
  assert.equal(h.engine.getStatus().attempts, 0);
  h.advance(60_000);
  assert.equal(h.sockets.length, 1, 'no reconnect scheduled after disconnect');
  h.engine.connect();
  h.sockets[1].open();
  assert.deepEqual(h.sockets[1].sent, ['while-offline']);
});

test('a factory that throws is treated as a failed attempt and retried', () => {
  let calls = 0;
  const h = harness(
    { reconnect: { initialDelayMs: 500, maxAttempts: 2, jitter: 0 } },
    {
      createWebSocket: (url, protocols) => {
        calls += 1;
        if (calls === 1) throw new Error('bad url');
        return new FakeSocket(url, protocols, h.sockets);
      },
    },
  );
  h.engine.connect();
  assert.equal(calls, 1);
  assert.equal(h.errors()[0].message, 'bad url');
  assert.equal(h.states().at(-1).state, 'reconnecting');
  assert.equal(h.states().at(-1).nextRetryMs, 500);
  h.advance(500);
  assert.equal(calls, 2);
  assert.equal(h.sockets.length, 1);
});

test('socket error events surface as error events without closing the socket', () => {
  const h = harness();
  h.engine.connect();
  h.sockets[0].open();
  h.sockets[0].error();
  assert.deepEqual(h.errors(), [{ message: 'socket error' }]);
  assert.equal(h.engine.getStatus().state, 'open');
});

test('stale sockets are ignored after a reconnect cycle moved on', () => {
  const h = harness({ reconnect: { initialDelayMs: 100, jitter: 0 } });
  h.engine.connect();
  const first = h.sockets[0];
  first.drop();
  h.advance(100);
  const second = h.sockets[1];
  second.open();
  // Late events from the abandoned socket must not change state or emit messages.
  first.onopen?.({});
  first.onmessage?.({ data: 'ghost' });
  first.onclose?.({ code: 1006, reason: 'late' });
  assert.equal(h.engine.getStatus().state, 'open');
  assert.equal(h.messages().length, 0);
});

test('WebBackgroundSocket exposes the plugin API over the engine', async () => {
  const sockets = [];
  globalThis.WebSocket = class {
    constructor(url, protocols) {
      this.inner = new FakeSocket(url, protocols, sockets);
    }
    get readyState() { return this.inner.readyState; }
    send(data) { return this.inner.send(data); }
    close(code, reason) { return this.inner.close(code, reason); }
    set onopen(fn) { this.inner.onopen = fn; }
    set onmessage(fn) { this.inner.onmessage = fn; }
    set onerror(fn) { this.inner.onerror = fn; }
    set onclose(fn) { this.inner.onclose = fn; }
  };
  const plugin = new WebBackgroundSocket();
  const seenMessages = [];
  const seenStates = [];
  const handle = await plugin.addListener('message', (message) => seenMessages.push(message.data));
  await plugin.addListener('stateChange', (change) => seenStates.push(change.state));
  assert.deepEqual(await plugin.status(), { state: 'closed', queued: 0, url: null, connectedAt: null, attempts: 0, native: false });
  const connected = await plugin.connect({ url: 'wss://example.test/web' });
  assert.equal(connected.state, 'connecting');
  assert.equal(sockets.length, 1);
  assert.deepEqual(await plugin.send({ data: 'queued-before-open' }), { sent: false, queued: true, queueSize: 1, dropped: false });
  sockets[0].open();
  sockets[0].receive('incoming');
  await handle.remove();
  sockets[0].receive('after-remove');
  assert.deepEqual(seenMessages, ['incoming']);
  assert.deepEqual(seenStates, ['connecting', 'open']);
  assert.deepEqual(sockets[0].sent, ['queued-before-open']);
  const status = await plugin.status();
  assert.equal(status.state, 'open');
  assert.equal(status.url, 'wss://example.test/web');
  assert.equal(status.native, false);
  await plugin.disconnect();
  assert.equal((await plugin.status()).state, 'closed');
  await plugin.removeAllListeners();
  assert.equal((await plugin.status()).state, 'closed');
});

test('WebBackgroundSocket send before connect is a no-op result', async () => {
  const plugin = new WebBackgroundSocket();
  assert.deepEqual(await plugin.send({ data: 'x' }), { sent: false, queued: false, queueSize: 0, dropped: false });
});
