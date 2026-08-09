export type RealtimeConnectionState =
  | "disconnected"
  | "connecting"
  | "connected"
  | "reconnecting"
  | "degraded";

export interface RealtimeCredentialProvider {
  getCredential(): Promise<string>;
  refreshCredential?(): Promise<string>;
}

export interface RealtimeSocketCloseEvent {
  code: number;
  wasClean?: boolean;
}

export interface RealtimeSocketMessageEvent {
  data: unknown;
}

export interface RealtimeSocket {
  onopen: (() => void) | null;
  onmessage: ((event: RealtimeSocketMessageEvent) => void) | null;
  onerror: (() => void) | null;
  onclose: ((event: RealtimeSocketCloseEvent) => void) | null;
  close(code?: number, reason?: string): void;
}

export interface RealtimeSocketContext {
  credential: string;
  generation: number;
}

export type RealtimeSocketFactory = (
  context: RealtimeSocketContext,
) => RealtimeSocket;

export interface RealtimeReconnectPolicy {
  maxAttempts: number;
  initialDelayMs: number;
  maximumDelayMs: number;
  multiplier: number;
  jitterRatio: number;
}

export interface RealtimeResyncContext {
  attempt: number;
  closeCode: number;
}

export type RealtimeDiagnostic =
  | { type: "connecting"; generation: number }
  | { type: "connected"; generation: number }
  | { type: "closed"; generation: number; closeCode: number }
  | { type: "socket_error"; generation: number }
  | { type: "reconnect_scheduled"; attempt: number; delayMs: number }
  | { type: "credential_refresh_requested"; attempt: number }
  | { type: "credential_acquisition_failed"; attempt: number }
  | { type: "resync_started"; attempt: number }
  | { type: "resync_completed"; attempt: number }
  | { type: "resync_failed"; attempt: number }
  | { type: "reconnect_exhausted"; attempts: number }
  | { type: "event_rejected"; generation: number }
  | { type: "event_handler_failed"; generation: number };

export interface RealtimeClientOptions<TEvent> {
  credentialProvider: RealtimeCredentialProvider;
  createSocket: RealtimeSocketFactory;
  decodeEvent(raw: unknown): TEvent | null;
  resync(context: RealtimeResyncContext): Promise<void>;
  reconnect?: Partial<RealtimeReconnectPolicy>;
  shouldRefreshCredential?(event: RealtimeSocketCloseEvent): boolean;
  shouldReconnect?(event: RealtimeSocketCloseEvent): boolean;
  random?: () => number;
}

export interface RealtimeSubscription {
  unsubscribe(): void;
}

export interface RealtimeClient<TEvent> {
  start(): Promise<void>;
  stop(): void;
  state(): RealtimeConnectionState;
  subscribe(consumer: (event: TEvent) => void): RealtimeSubscription;
  subscribeState(
    consumer: (state: RealtimeConnectionState) => void,
  ): RealtimeSubscription;
  subscribeDiagnostics(
    consumer: (diagnostic: RealtimeDiagnostic) => void,
  ): RealtimeSubscription;
}
