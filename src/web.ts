import type {
  BackgroundSocketPlugin,
  ConnectionResult,
  ErrorListener,
  ListenerHandle,
  MessageListener,
  SendOptions,
  SendResult,
  SocketError,
  SocketMessage,
  SocketOptions,
  SocketStateChange,
  SocketStatus,
  StateListener,
} from './definitions.js';
import { SocketEngine, type EngineDeps, type EngineEvent } from './engine.js';

type AnyListener = (payload: never) => void;

/**
 * Browser fallback with the same API as the Android plugin. The socket is a
 * plain browser WebSocket (so it is frozen by the page lifecycle exactly like
 * the native plugin's problem statement), wrapped with the reconnect backoff,
 * offline queue and event model the native service also implements.
 */
export class WebBackgroundSocket implements BackgroundSocketPlugin {
  private engine: SocketEngine | null = null;
  private readonly listeners = new Map<string, Set<AnyListener>>();
  private readonly deps: EngineDeps;

  constructor(deps: EngineDeps = {}) {
    this.deps = deps;
  }

  async connect(options: SocketOptions): Promise<ConnectionResult> {
    if (this.engine) this.engine.disconnect();
    this.engine = new SocketEngine(options, (event) => this.dispatch(event), this.deps);
    this.engine.connect();
    return { state: this.engine.getStatus().state };
  }

  async send(options: { data: string } & SendOptions): Promise<SendResult> {
    if (!this.engine) return { sent: false, queued: false, queueSize: 0, dropped: false };
    return this.engine.send(options.data, options.queueIfOffline ?? true);
  }

  async disconnect(): Promise<void> {
    this.engine?.disconnect();
  }

  async status(): Promise<SocketStatus> {
    if (!this.engine) {
      return { state: 'closed', queued: 0, url: null, connectedAt: null, attempts: 0, native: false };
    }
    return this.engine.getStatus(false);
  }

  addListener(eventName: 'message', listener: MessageListener): Promise<ListenerHandle>;
  addListener(eventName: 'stateChange', listener: StateListener): Promise<ListenerHandle>;
  addListener(eventName: 'error', listener: ErrorListener): Promise<ListenerHandle>;
  async addListener(eventName: string, listener: AnyListener): Promise<ListenerHandle> {
    const set = this.listeners.get(eventName) ?? new Set<AnyListener>();
    set.add(listener);
    this.listeners.set(eventName, set);
    return {
      remove: async () => {
        set.delete(listener);
      },
    };
  }

  async removeAllListeners(): Promise<void> {
    this.listeners.clear();
  }

  private dispatch(event: EngineEvent): void {
    if (event.type === 'message') this.notify<SocketMessage>('message', event.message);
    else if (event.type === 'state') this.notify<SocketStateChange>('stateChange', event.change);
    else this.notify<SocketError>('error', event.error);
  }

  private notify<T>(eventName: string, payload: T): void {
    const set = this.listeners.get(eventName);
    if (!set) return;
    for (const listener of [...set]) {
      try {
        (listener as (value: T) => void)(payload);
      } catch {
        /* a throwing listener must not break the socket */
      }
    }
  }
}
