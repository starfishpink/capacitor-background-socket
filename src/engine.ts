import type {
  ReconnectOptions,
  SendResult,
  SocketError,
  SocketMessage,
  SocketOptions,
  SocketState,
  SocketStateChange,
  SocketStatus,
} from './definitions.js';

/** Minimal structural view of a WebSocket, so tests and React Native can inject their own. */
export interface WebSocketLike {
  /** 0 CONNECTING, 1 OPEN, 2 CLOSING, 3 CLOSED */
  readonly readyState: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  onopen: ((event?: unknown) => void) | null;
  onmessage: ((event: { data: unknown }) => void) | null;
  onerror: ((event?: unknown) => void) | null;
  onclose: ((event?: { code?: number; reason?: string; wasClean?: boolean }) => void) | null;
}

export type WebSocketFactory = (url: string, protocols?: string[]) => WebSocketLike;

export interface EngineDeps {
  createWebSocket?: WebSocketFactory;
  now?: () => number;
  setTimeout?: (handler: () => void, ms: number) => unknown;
  clearTimeout?: (handle: unknown) => void;
  random?: () => number;
}

export type EngineEvent =
  | { type: 'message'; message: SocketMessage }
  | { type: 'state'; change: SocketStateChange }
  | { type: 'error'; error: SocketError };

const OPEN = 1;

export const DEFAULT_RECONNECT: Required<ReconnectOptions> = {
  enabled: true,
  initialDelayMs: 1000,
  maxDelayMs: 30000,
  multiplier: 2,
  maxAttempts: 0,
  jitter: 0.2,
};

/**
 * Framework-free socket engine shared by the web fallback and mirrored by the
 * Android service: state machine, exponential backoff with jitter, a bounded
 * FIFO offline queue and an event stream. It never imports Capacitor, so it
 * runs in the browser, in Node tests, or inside a React Native app.
 */
export class SocketEngine {
  private readonly options: SocketOptions;
  private readonly emit: (event: EngineEvent) => void;
  private readonly deps: Required<EngineDeps>;
  private readonly reconnect: Required<ReconnectOptions>;
  private readonly maxQueueSize: number;

  private state: SocketState = 'closed';
  private socket: WebSocketLike | null = null;
  private queue: string[] = [];
  private attempts = 0;
  private connectedAt: number | null = null;
  private retryTimer: unknown = null;
  private messageCounter = 0;
  private wanted = false;

  constructor(options: SocketOptions, emit: (event: EngineEvent) => void, deps: EngineDeps = {}) {
    this.options = options;
    this.emit = emit;
    this.deps = {
      createWebSocket:
        deps.createWebSocket ??
        ((url, protocols) => new WebSocket(url, protocols) as unknown as WebSocketLike),
      now: deps.now ?? (() => Date.now()),
      setTimeout: deps.setTimeout ?? ((handler, ms) => setTimeout(handler, ms)),
      clearTimeout: deps.clearTimeout ?? ((handle) => clearTimeout(handle as ReturnType<typeof setTimeout>)),
      random: deps.random ?? (() => Math.random()),
    };
    this.reconnect = { ...DEFAULT_RECONNECT, ...(options.reconnect ?? {}) };
    this.maxQueueSize = Math.max(0, options.maxQueueSize ?? 200);
  }

  getStatus(native = false): SocketStatus {
    return {
      state: this.state,
      queued: this.queue.length,
      url: this.options.url,
      connectedAt: this.connectedAt,
      attempts: this.attempts,
      native,
    };
  }

  /** Starts connecting. Calling it while already connecting or open is a no-op. */
  connect(): void {
    if (this.state === 'connecting' || this.state === 'open' || this.state === 'reconnecting') return;
    this.wanted = true;
    this.attempts = 0;
    this.openSocket('connect');
  }

  /** Closes on purpose; no reconnect is scheduled afterwards. */
  disconnect(): void {
    this.wanted = false;
    this.clearRetry();
    const socket = this.socket;
    this.socket = null;
    if (socket) this.detach(socket);
    this.connectedAt = null;
    this.attempts = 0;
    try {
      if (socket && socket.readyState !== 3) socket.close(1000, 'client disconnect');
    } catch {
      /* closing a socket that is already gone is fine */
    }
    this.setState('closed', 'client', this.attempts);
  }

  send(data: string, queueIfOffline = true): SendResult {
    const socket = this.socket;
    if (this.state === 'open' && socket && socket.readyState === OPEN) {
      try {
        socket.send(data);
        return { sent: true, queued: false, queueSize: this.queue.length, dropped: false };
      } catch (error) {
        this.emitError(error instanceof Error ? error.message : String(error));
        // Fall through: treat as offline and queue below.
      }
    }
    if (!queueIfOffline) {
      return { sent: false, queued: false, queueSize: this.queue.length, dropped: false };
    }
    let dropped = false;
    if (this.maxQueueSize === 0) {
      return { sent: false, queued: false, queueSize: 0, dropped: true };
    }
    if (this.queue.length >= this.maxQueueSize) {
      this.queue.shift();
      dropped = true;
    }
    this.queue.push(data);
    return { sent: false, queued: true, queueSize: this.queue.length, dropped };
  }

  private openSocket(reason: string): void {
    if (!this.wanted) return;
    this.setState(reason === 'connect' ? 'connecting' : 'reconnecting', reason, this.attempts);
    let socket: WebSocketLike;
    try {
      socket = this.deps.createWebSocket(this.options.url, this.options.protocols);
    } catch (error) {
      this.emitError(error instanceof Error ? error.message : String(error));
      this.handleDown('error', undefined);
      return;
    }
    this.socket = socket;
    socket.onopen = () => {
      if (this.socket !== socket) return;
      this.connectedAt = this.deps.now();
      this.attempts = 0;
      this.setState('open', 'open', 0);
      this.flushQueue(socket);
    };
    socket.onmessage = (event) => {
      if (this.socket !== socket) return;
      const data = typeof event.data === 'string' ? event.data : String(event.data);
      this.emit({
        type: 'message',
        message: { id: `m${++this.messageCounter}`, data, receivedAt: this.deps.now() },
      });
    };
    socket.onerror = () => {
      if (this.socket !== socket) return;
      this.emitError('socket error');
    };
    socket.onclose = (event) => {
      if (this.socket !== socket) return;
      this.handleDown(event?.reason || 'closed', event?.code);
    };
  }

  /** Called when the active socket closed (or could not be created). */
  /** Called when the active socket closed (or could not be created). */
  private handleDown(detail: string, code?: number): void {
    const reason = code === undefined ? detail : `${detail} (code ${code})`;
    const socket = this.socket;
    this.socket = null;
    if (socket) this.detach(socket);
    this.connectedAt = null;
    if (!this.wanted) {
      this.setState('closed', 'client', this.attempts, reason);
      return;
    }
    if (!this.reconnect.enabled) {
      this.setState('closed', 'closed', this.attempts, reason);
      return;
    }
    if (this.reconnect.maxAttempts > 0 && this.attempts >= this.reconnect.maxAttempts) {
      this.wanted = false;
      this.setState('closed', 'give-up', this.attempts, reason);
      return;
    }
    this.attempts += 1;
    const delay = this.backoffDelay(this.attempts);
    this.setState('reconnecting', 'reconnecting', this.attempts, reason, delay);
    this.retryTimer = this.deps.setTimeout(() => {
      this.retryTimer = null;
      this.openSocket('retry');
    }, delay);
  }

  /** delay(n) = min(maxDelayMs, initialDelayMs * multiplier^(n-1)) scaled by jitter. */
  backoffDelay(attempt: number): number {
    const base = Math.min(
      this.reconnect.maxDelayMs,
      this.reconnect.initialDelayMs * Math.pow(this.reconnect.multiplier, Math.max(0, attempt - 1)),
    );
    const jitter = Math.min(1, Math.max(0, this.reconnect.jitter));
    const scaled = base * (1 - jitter + this.deps.random() * jitter * 2);
    return Math.max(0, Math.round(scaled));
  }

  private flushQueue(socket: WebSocketLike): void {
    while (this.queue.length > 0 && this.socket === socket && socket.readyState === OPEN) {
      const next = this.queue.shift() as string;
      try {
        socket.send(next);
      } catch (error) {
        // Put the frame back at the front and let the close handler retry.
        this.queue.unshift(next);
        this.emitError(error instanceof Error ? error.message : String(error));
        return;
      }
    }
  }

  private detach(socket: WebSocketLike): void {
    socket.onopen = null;
    socket.onmessage = null;
    socket.onerror = null;
    socket.onclose = null;
  }

  private clearRetry(): void {
    if (this.retryTimer !== null) {
      this.deps.clearTimeout(this.retryTimer);
      this.retryTimer = null;
    }
  }

  private setState(state: SocketState, reason: string, attempt: number, detail?: string, nextRetryMs?: number): void {
    this.state = state;
    const change: SocketStateChange = { state, reason, attempt };
    if (nextRetryMs !== undefined) change.nextRetryMs = nextRetryMs;
    if (detail !== undefined) change.detail = detail;
    this.emit({ type: 'state', change });
  }

  private emitError(message: string): void {
    this.emit({ type: 'error', error: { message } });
  }
}
