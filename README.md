# capacitor-background-socket

A Capacitor plugin for one specific, annoying problem: **a WebSocket in a Capacitor app dies when the app goes to the background.** Android freezes the WebView's JS (timers, heartbeats, reconnect loops), so the socket starves and messages are late or lost. This plugin moves the connection into a native foreground service (OkHttp), keeps the same socket semantics in JS, and falls back to a plain browser `WebSocket` on the web with the exact same API — plus reconnect backoff, an offline queue and typed events on both platforms.

```
Capacitor app (JS)
  └─ BackgroundSocket.connect / send / disconnect / status
       ├─ Android: BackgroundSocketPlugin.kt → BackgroundSocketService.kt (foreground service + OkHttp WebSocket)
       └─ Web:     WebBackgroundSocket (browser WebSocket + SocketEngine fallback)
```

## Status (read this first)

| Layer | State |
| --- | --- |
| TypeScript API, `SocketEngine` (state machine, backoff + jitter, offline queue), web fallback | **Implemented and unit-tested** — `npm test` runs 19 tests on Node 22, no device needed |
| Android native layer (`android/src/main/.../*.kt`, manifest, gradle) | **Written but not yet compiled or device-tested** — this repository was produced without the Android SDK. Expect to run `./gradlew :capacitor-background-socket:assembleDebug` and fix small compile issues before publishing a version people depend on |

If you need something battle-tested *today*, do not point production at `0.1.0` until the Android row above says "verified on device".

## Install (after publishing)

```bash
npm install capacitor-background-socket
npx cap sync android
```

No `AndroidManifest.xml` edits are needed in the host app: the plugin's own manifest already declares the service (`foregroundServiceType="dataSync"`) and the `INTERNET` / `FOREGROUND_SERVICE` / `FOREGROUND_SERVICE_DATA_SYNC` / `POST_NOTIFICATIONS` permissions, and the Android manifest merger picks them up.

On Android 13+ request notification permission from the app if you want the ongoing notification to be visible (`@capacitor/local-notifications` or a one-line `requestPermissions` call); the foreground service still runs without it.

## Usage

```ts
import { BackgroundSocket } from 'capacitor-background-socket';

const states: string[] = [];
BackgroundSocket.addListener('stateChange', (change) => {
  states.push(`${change.state}(${change.reason}, attempt ${change.attempt})`);
  if (change.nextRetryMs) console.log(`retrying in ${change.nextRetryMs} ms`);
});
BackgroundSocket.addListener('message', (message) => {
  console.log(message.id, message.data, message.receivedAt);
});
BackgroundSocket.addListener('error', (error) => console.warn(error.message));

await BackgroundSocket.connect({
  url: 'wss://chat.example.com/ws',
  headers: { Authorization: 'Bearer …' },        // Android only; browsers cannot set WS headers
  heartbeatIntervalMs: 30000,                    // Android: OkHttp protocol-level ping
  reconnect: { initialDelayMs: 1000, maxDelayMs: 30000, multiplier: 2, jitter: 0.2, maxAttempts: 0 },
  maxQueueSize: 200,
  keepAliveInBackground: true,
  notification: { title: 'Connected', text: 'Keeping chat online', channelId: 'chat_socket' },
});

// While offline the frame is queued (oldest dropped when the queue is full)
const result = await BackgroundSocket.send({ data: JSON.stringify({ type: 'ping' }) });
// -> { sent: false, queued: true, queueSize: 1, dropped: false }

console.log(await BackgroundSocket.status());
// -> { state: 'connecting' | 'open' | 'reconnecting' | 'closed', queued, url, connectedAt, attempts, native }

await BackgroundSocket.disconnect();
```

## API

| Method | Returns | Notes |
| --- | --- | --- |
| `connect(options)` | `{ state }` | Starts the attempt; resolves before the socket is open. Calling it while already connecting/open is a no-op. |
| `send({ data, queueIfOffline? })` | `{ sent, queued, queueSize, dropped }` | Text frames only in 0.1. `queueIfOffline` defaults to `true`; when the queue is full the oldest frame is dropped (`dropped: true`). |
| `disconnect()` | `void` | Closes on purpose, stops reconnecting and (Android) stops the foreground service. The offline queue is kept for the next `connect()`. |
| `status()` | `SocketStatus` | `native` is `true` on Android, `false` on the web fallback. |
| `addListener('message' \| 'stateChange' \| 'error', fn)` | `{ remove() }` | A throwing listener never breaks the socket. |
| `removeAllListeners()` | `void` | Removes every listener. |

### `SocketOptions`

| Field | Default | Meaning |
| --- | --- | --- |
| `url` | required | `ws://` or `wss://` endpoint |
| `headers` | `{}` | Extra handshake headers (Android only) |
| `protocols` | `[]` | WebSocket subprotocols |
| `heartbeatIntervalMs` | `30000` | Protocol-level ping (Android, OkHttp `pingInterval`); `0` disables. The web fallback does not send application-level pings. |
| `reconnect.enabled` | `true` | Set `false` to close after the first drop |
| `reconnect.initialDelayMs` | `1000` | First retry delay |
| `reconnect.maxDelayMs` | `30000` | Backoff cap |
| `reconnect.multiplier` | `2` | Exponential factor |
| `reconnect.maxAttempts` | `0` | `0` = retry forever; otherwise give up with `reason: 'give-up'` |
| `reconnect.jitter` | `0.2` | Delay is scaled into `[1-jitter, 1+jitter]` |
| `maxQueueSize` | `200` | Frames kept while offline; `0` disables queueing |
| `keepAliveInBackground` | `true` | Android foreground service while the socket is open |
| `notification` | see below | Ongoing notification text (`title`, `text`, `channelId`, `channelName`, `smallIcon`) |

### Events

- `message`: `{ id, data, receivedAt }` — `id` is monotonic (`m1`, `m2`, …), `data` is the text payload.
- `stateChange`: `{ state, reason, attempt, nextRetryMs?, detail? }` — states are `closed → connecting → open → reconnecting → open | closed`. Reasons: `connect`, `open`, `retry`, `reconnecting`, `client`, `closed`, `give-up`.
- `error`: `{ message }` — transport errors and failed sends; an error does not close the socket by itself.

### Reconnect contract (identical on Android and web)

1. A drop while "wanted" schedules retry `n` (1-based) after `min(maxDelayMs, initialDelayMs × multiplier^(n-1))` scaled by jitter.
2. `stateChange` is emitted with `state: 'reconnecting'`, `attempt: n`, `nextRetryMs` before the timer starts.
3. A successful open resets `attempts` to `0` and flushes the offline queue in FIFO order.
4. `maxAttempts > 0` and `attempts >= maxAttempts` closes the socket with `reason: 'give-up'`; no further timers.
5. `disconnect()` always ends in `closed` with `reason: 'client'` and cancels pending timers.

## Android implementation notes

- `BackgroundSocketService` (foreground service, type `dataSync`) owns the `OkHttpClient`, the `WebSocket`, the reconnect `Handler` and an `ArrayDeque` offline queue. `SocketBridge` is the single wiring point to the plugin's `notifyListeners`.
- Backoff, queue and state names mirror `src/engine.ts` line for line; if you change one, change the other and add a test to `test/engine.test.mjs`.
- The ongoing notification is created with `NotificationManager.IMPORTANCE_LOW`, `setOngoing(true)` and `setSilent(true)`. `smallIcon` is resolved as a drawable resource name in the host app and falls back to `android.R.drawable.stat_notify_sync`.
- `startForeground()` is called with the `dataSync` type on API 29+. Android 12+ forbids starting a foreground service from the background: call `connect()` from a visible activity (or a `POST_NOTIFICATIONS` permission prompt flow), not from a background worker.
- OEM battery savers (Xiaomi, Huawei, OPPO, vivo, …) can still kill services; document the "autostart / battery optimisation" whitelist step for your users.
- Foreground service `dataSync` has a system-enforced time limit on Android 15 (6 hours per 24h for `dataSync`). For long-lived chat sockets consider switching the type to `specialUse` or re-evaluating `connectedDevice`; this is a policy decision per app.

## Web fallback

`WebBackgroundSocket` exposes the same plugin surface in the browser using `globalThis.WebSocket`. It does **not** solve backgrounding (browsers freeze the page too) — it exists so the same app code, the same queue semantics and the same events work in `ionic serve` / PWA builds, and so the contract can be unit-tested without a device. `SocketEngine` accepts injected `createWebSocket`, timers and `random`, so tests simulate connections, drops, timers and jitter deterministically.

## Development

```bash
npm install
npm run build      # tsc -> dist/
npm test           # build + 19 node:test cases
```

Roadmap: Android compile + device verification (background 5 minutes, 100 queued messages delivered in order), iOS implementation, binary frames, JUnit-friendly test harness, integration recipe with `@capacitor-community/http`.

## License

[MIT](LICENSE) © 2026 starfishpink
