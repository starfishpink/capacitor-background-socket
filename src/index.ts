import { registerPlugin } from '@capacitor/core';
import type { BackgroundSocketPlugin } from './definitions.js';

/**
 * On Android this binds to the native `BackgroundSocket` plugin
 * (src/main/java/.../BackgroundSocketPlugin.kt). In a browser it resolves to
 * the web fallback. Import from 'capacitor-background-socket' in app code.
 */
const BackgroundSocket = registerPlugin<BackgroundSocketPlugin>('BackgroundSocket', {
  web: () => import('./web.js').then((m) => new m.WebBackgroundSocket()),
});

export * from './definitions.js';
export { SocketEngine, DEFAULT_RECONNECT } from './engine.js';
export type { EngineDeps, EngineEvent, WebSocketFactory, WebSocketLike } from './engine.js';
export { WebBackgroundSocket } from './web.js';
export { BackgroundSocket };
