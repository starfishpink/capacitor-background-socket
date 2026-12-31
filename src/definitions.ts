export type SocketState = 'closed' | 'connecting' | 'open' | 'reconnecting';

export interface ReconnectOptions {
  /** default true */
  enabled?: boolean;
  /** delay before the first retry, default 1000 ms */
  initialDelayMs?: number;
  /** upper bound for the backoff delay, default 30000 ms */
  maxDelayMs?: number;
  /** backoff multiplier, default 2 */
  multiplier?: number;
  /** give up after this many consecutive failures; 0 or undefined = retry forever */
  maxAttempts?: number;
  /** random spread, 0..1 (default 0.2): the delay is scaled into [1 - jitter, 1 + jitter] */
  jitter?: number;
}

export interface NotificationOptions {
  /** notification title shown while the socket is kept alive (Android) */
  title?: string;
  /** notification body (Android) */
  text?: string;
  /** notification channel id (Android 8+), default `background_socket` */
  channelId?: string;
  /** notification channel name, default `Background connection` */
  channelName?: string;
  /** small icon resource name in the host app, default `ic_stat_icon_config_sample` */
  smallIcon?: string;
}

export interface SocketOptions {
  url: string;
  /** extra headers sent with the WebSocket handshake (Android native only; browsers do not allow it) */
  headers?: Record<string, string>;
  /** subprotocols */
  protocols?: string[];
  /** protocol-level ping interval in ms (Android native only, OkHttp pingInterval), default 30000; 0 disables */
  heartbeatIntervalMs?: number;
  reconnect?: ReconnectOptions;
  /** messages kept while offline before the oldest is dropped, default 200 */
  maxQueueSize?: number;
  /** keep the Android foreground service (and the notification) while the socket is open, default true */
  keepAliveInBackground?: boolean;
  notification?: NotificationOptions;
}

export interface SocketMessage {
  /** monotonic message id assigned by the plugin */
  id: string;
  /** text frame payload (binary frames are not supported in v0.1) */
  data: string;
  /** epoch ms when the plugin received the message */
  receivedAt: number;
}

export interface SocketStateChange {
  state: SocketState;
  /** why the state changed: "connect", "open", "closed", "error", "client", "give-up", ... */
  reason: string;
  /** consecutive failure count for the current reconnect cycle */
  attempt: number;
  /** for "reconnecting": delay until the next attempt */
  nextRetryMs?: number;
  /** close code / transport error message, when known */
  detail?: string;
}

export interface SocketError {
  message: string;
  /** transport close code when the error came from a close/error event */
  code?: number;
}

export interface SendOptions {
  /** queue the message while offline instead of rejecting it, default true */
  queueIfOffline?: boolean;
}

export interface SendResult {
  /** true when the frame was handed to an open socket */
  sent: boolean;
  /** true when the frame was appended to the offline queue */
  queued: boolean;
  /** messages still waiting in the queue */
  queueSize: number;
  /** true when the queue was full and the oldest queued message was dropped to make room */
  dropped: boolean;
}

export interface SocketStatus {
  state: SocketState;
  queued: number;
  url: string | null;
  /** epoch ms of the current open connection, null when not open */
  connectedAt: number | null;
  /** consecutive failure count for the current reconnect cycle */
  attempts: number;
  /** true when the native (Android) implementation is in use */
  native: boolean;
}

export interface ConnectionResult {
  state: SocketState;
}

export interface ListenerHandle {
  remove: () => Promise<void>;
}

export type MessageListener = (message: SocketMessage) => void;
export type StateListener = (change: SocketStateChange) => void;
export type ErrorListener = (error: SocketError) => void;

export interface BackgroundSocketPlugin {
  /** Open the socket. Resolves once the attempt has been started, not when it is open. */
  connect(options: SocketOptions): Promise<ConnectionResult>;
  /** Send one text frame; queued while offline unless `queueIfOffline: false`. */
  send(options: { data: string } & SendOptions): Promise<SendResult>;
  /** Close the socket on purpose and stop reconnecting. */
  disconnect(): Promise<void>;
  /** Snapshot of the current state. */
  status(): Promise<SocketStatus>;
  addListener(eventName: 'message', listener: MessageListener): Promise<ListenerHandle>;
  addListener(eventName: 'stateChange', listener: StateListener): Promise<ListenerHandle>;
  addListener(eventName: 'error', listener: ErrorListener): Promise<ListenerHandle>;
  removeAllListeners(): Promise<void>;
}
