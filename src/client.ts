import type {
  RealtimeClient,
  RealtimeClientOptions,
  RealtimeConnectionState,
  RealtimeDiagnostic,
  RealtimeReconnectPolicy,
  RealtimeSocket,
  RealtimeSocketCloseEvent,
  RealtimeSubscription,
} from "./types";

const STABLE_CONNECTION_MS = 30_000;

const DEFAULT_RECONNECT_POLICY: RealtimeReconnectPolicy = {
  maxAttempts: 5,
  initialDelayMs: 400,
  maximumDelayMs: 8_000,
  multiplier: 2,
  jitterRatio: 0,
};

function boundedNumber(
  value: number,
  fallback: number,
  minimum: number,
): number {
  return Number.isFinite(value) ? Math.max(minimum, value) : fallback;
}

function normalizePolicy(
  supplied: Partial<RealtimeReconnectPolicy> | undefined,
): RealtimeReconnectPolicy {
  return {
    maxAttempts: Math.floor(
      boundedNumber(
        supplied?.maxAttempts ?? DEFAULT_RECONNECT_POLICY.maxAttempts,
        DEFAULT_RECONNECT_POLICY.maxAttempts,
        0,
      ),
    ),
    initialDelayMs: boundedNumber(
      supplied?.initialDelayMs ?? DEFAULT_RECONNECT_POLICY.initialDelayMs,
      DEFAULT_RECONNECT_POLICY.initialDelayMs,
      0,
    ),
    maximumDelayMs: boundedNumber(
      supplied?.maximumDelayMs ?? DEFAULT_RECONNECT_POLICY.maximumDelayMs,
      DEFAULT_RECONNECT_POLICY.maximumDelayMs,
      0,
    ),
    multiplier: boundedNumber(
      supplied?.multiplier ?? DEFAULT_RECONNECT_POLICY.multiplier,
      DEFAULT_RECONNECT_POLICY.multiplier,
      1,
    ),
    jitterRatio: Math.min(
      1,
      boundedNumber(
        supplied?.jitterRatio ?? DEFAULT_RECONNECT_POLICY.jitterRatio,
        DEFAULT_RECONNECT_POLICY.jitterRatio,
        0,
      ),
    ),
  };
}

function subscription(remove: () => void): RealtimeSubscription {
  return { unsubscribe: remove };
}

export function createRealtimeClient<TEvent>(
  options: RealtimeClientOptions<TEvent>,
): RealtimeClient<TEvent> {
  const policy = normalizePolicy(options.reconnect);
  const eventConsumers = new Set<(event: TEvent) => void>();
  const stateConsumers = new Set<(state: RealtimeConnectionState) => void>();
  const diagnosticConsumers = new Set<(event: RealtimeDiagnostic) => void>();
  let connectionState: RealtimeConnectionState = "disconnected";
  let active = false;
  let lifecycle = 0;
  let generation = 0;
  let reconnectAttempts = 0;
  let socket: RealtimeSocket | null = null;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let credential: string | null = null;

  const current = (expectedLifecycle: number, expectedGeneration?: number) =>
    active &&
    lifecycle === expectedLifecycle &&
    (expectedGeneration === undefined || generation === expectedGeneration);

  // A callback can synchronously stop, restart, or close the current socket.
  const checkpoint = () => {
    const epoch = lifecycle;
    const id = generation;
    const transport = socket;
    return () =>
      lifecycle === epoch && generation === id && socket === transport;
  };

  const emitDiagnostic = (diagnostic: RealtimeDiagnostic) => {
    const unchanged = checkpoint();
    for (const consumer of diagnosticConsumers) {
      if (!unchanged() || !active) return;
      try {
        consumer(diagnostic);
      } catch {
        // Diagnostics are observational and cannot affect the lifecycle.
      }
    }
  };

  const setState = (state: RealtimeConnectionState) => {
    if (connectionState === state) return;
    connectionState = state;
    const unchanged = checkpoint();
    for (const consumer of stateConsumers) {
      if (!unchanged() || state !== connectionState) return;
      try {
        consumer(state);
      } catch {
        // State observers are isolated from the connection lifecycle.
      }
    }
  };

  const detachSocket = (target: RealtimeSocket | null) => {
    if (!target) return;
    target.onopen = null;
    target.onmessage = null;
    target.onerror = null;
    target.onclose = null;
  };

  const reconnectDelay = (attempt: number) => {
    const exponential = Math.min(
      policy.maximumDelayMs,
      policy.initialDelayMs * policy.multiplier ** Math.max(0, attempt - 1),
    );
    let random = 0.5;
    try {
      random = Math.min(1, Math.max(0, (options.random ?? Math.random)()));
    } catch {
      // A diagnostic-only jitter source cannot disrupt reconnect.
    }
    const jitterMultiplier = 1 + policy.jitterRatio * (2 * random - 1);
    return Math.max(0, Math.round(exponential * jitterMultiplier));
  };

  const degrade = (diagnostic: RealtimeDiagnostic) => {
    const unchanged = checkpoint();
    emitDiagnostic(diagnostic);
    if (unchanged()) setState("degraded");
  };

  const openSocket = (nextCredential: string, expectedLifecycle: number) => {
    if (!current(expectedLifecycle)) return;
    const nextGeneration = generation + 1;
    generation = nextGeneration;
    emitDiagnostic({ type: "connecting", generation: nextGeneration });
    if (!current(expectedLifecycle, nextGeneration)) return;
    let nextSocket: RealtimeSocket;
    try {
      nextSocket = options.createSocket({
        credential: nextCredential,
        generation: nextGeneration,
      });
    } catch {
      if (current(expectedLifecycle, nextGeneration))
        degrade({ type: "socket_error", generation: nextGeneration });
      return;
    }
    if (!current(expectedLifecycle, nextGeneration)) {
      detachSocket(nextSocket);
      try {
        nextSocket.close(1000, "obsolete_generation");
      } catch {
        // The obsolete socket is already unusable.
      }
      return;
    }
    socket = nextSocket;

    const attached = checkpoint();
    let openedAt: number | undefined;
    nextSocket.onopen = () => {
      if (!current(expectedLifecycle, nextGeneration) || socket !== nextSocket)
        return;
      openedAt ??= performance.now();
      setState("connected");
      if (!attached()) return;
      emitDiagnostic({ type: "connected", generation: nextGeneration });
    };
    nextSocket.onmessage = (message) => {
      if (!current(expectedLifecycle, nextGeneration) || socket !== nextSocket)
        return;
      let decoded: TEvent | null;
      try {
        decoded = options.decodeEvent(message.data);
      } catch {
        decoded = null;
      }
      if (!attached()) return;
      if (decoded === null) {
        emitDiagnostic({ type: "event_rejected", generation: nextGeneration });
        return;
      }
      for (const consumer of eventConsumers) {
        if (!attached()) return;
        try {
          consumer(decoded);
        } catch {
          if (!attached()) return;
          emitDiagnostic({
            type: "event_handler_failed",
            generation: nextGeneration,
          });
        }
      }
    };
    nextSocket.onerror = () => {
      if (!current(expectedLifecycle, nextGeneration) || socket !== nextSocket)
        return;
      emitDiagnostic({ type: "socket_error", generation: nextGeneration });
    };
    nextSocket.onclose = (closeEvent) => {
      if (!current(expectedLifecycle, nextGeneration) || socket !== nextSocket)
        return;
      if (
        openedAt !== undefined &&
        performance.now() - openedAt >= STABLE_CONNECTION_MS
      ) {
        reconnectAttempts = 0;
      }
      socket = null;
      const closed = checkpoint();
      detachSocket(nextSocket);
      if (!closed()) return;
      emitDiagnostic({
        type: "closed",
        generation: nextGeneration,
        closeCode: closeEvent.code,
      });
      if (!closed()) return;
      let shouldReconnect = closeEvent.code !== 1000;
      try {
        shouldReconnect =
          options.shouldReconnect?.(closeEvent) ?? shouldReconnect;
      } catch {
        if (current(expectedLifecycle, nextGeneration))
          degrade({ type: "socket_error", generation: nextGeneration });
        return;
      }
      if (!closed()) return;
      if (!shouldReconnect) {
        setState("disconnected");
        return;
      }
      if (reconnectAttempts >= policy.maxAttempts) {
        degrade({ type: "reconnect_exhausted", attempts: reconnectAttempts });
        return;
      }
      reconnectAttempts += 1;
      setState("reconnecting");
      if (!closed()) return;
      const delayMs = reconnectDelay(reconnectAttempts);
      if (!closed()) return;
      emitDiagnostic({
        type: "reconnect_scheduled",
        attempt: reconnectAttempts,
        delayMs,
      });
      if (!closed()) return;
      reconnectTimer = setTimeout(() => {
        if (!closed()) return;
        reconnectTimer = null;
        void reconnect(closeEvent, expectedLifecycle);
      }, delayMs);
    };
  };

  const reconnect = async (
    closeEvent: RealtimeSocketCloseEvent,
    expectedLifecycle: number,
  ) => {
    if (!current(expectedLifecycle)) return;
    const pending = checkpoint();
    const attempt = reconnectAttempts;
    let nextCredential = credential;
    let shouldRefresh = false;
    try {
      shouldRefresh = options.shouldRefreshCredential?.(closeEvent) ?? false;
    } catch {
      if (pending())
        degrade({ type: "credential_acquisition_failed", attempt });
      return;
    }
    if (!pending()) return;
    if (shouldRefresh) {
      emitDiagnostic({ type: "credential_refresh_requested", attempt });
      if (!pending()) return;
      try {
        nextCredential =
          await (options.credentialProvider.refreshCredential?.() ??
            options.credentialProvider.getCredential());
      } catch {
        if (pending()) {
          degrade({ type: "credential_acquisition_failed", attempt });
        }
        return;
      }
    }
    if (!pending()) return;
    if (nextCredential === null) {
      try {
        nextCredential = await options.credentialProvider.getCredential();
      } catch {
        if (pending()) {
          degrade({ type: "credential_acquisition_failed", attempt });
        }
        return;
      }
    }
    if (!pending()) return;
    credential = nextCredential;
    emitDiagnostic({ type: "resync_started", attempt });
    if (!pending()) return;
    try {
      await options.resync({ attempt, closeCode: closeEvent.code });
    } catch {
      if (pending()) {
        degrade({ type: "resync_failed", attempt });
      }
      return;
    }
    if (!pending()) return;
    emitDiagnostic({ type: "resync_completed", attempt });
    openSocket(nextCredential, expectedLifecycle);
  };

  return {
    async start() {
      if (active) return;
      active = true;
      lifecycle += 1;
      const expectedLifecycle = lifecycle;
      reconnectAttempts = 0;
      setState("connecting");
      if (!current(expectedLifecycle)) return;
      let initialCredential: string;
      try {
        initialCredential = await options.credentialProvider.getCredential();
      } catch {
        if (current(expectedLifecycle)) {
          degrade({ type: "credential_acquisition_failed", attempt: 0 });
        }
        return;
      }
      if (!current(expectedLifecycle)) return;
      credential = initialCredential;
      openSocket(initialCredential, expectedLifecycle);
    },

    stop() {
      if (!active && connectionState === "disconnected") return;
      active = false;
      lifecycle += 1;
      generation += 1;
      credential = null;
      reconnectAttempts = 0;
      if (reconnectTimer !== null) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
      const activeSocket = socket;
      socket = null;
      const stopped = checkpoint();
      detachSocket(activeSocket);
      if (activeSocket) {
        try {
          activeSocket.close(1000, "client_shutdown");
        } catch {
          // Cleanup remains complete when a transport cannot close again.
        }
      }
      if (stopped()) setState("disconnected");
    },

    state() {
      return connectionState;
    },

    subscribe(consumer) {
      eventConsumers.add(consumer);
      return subscription(() => eventConsumers.delete(consumer));
    },

    subscribeState(consumer) {
      stateConsumers.add(consumer);
      try {
        consumer(connectionState);
      } catch {
        // State observers are isolated from the connection lifecycle.
      }
      return subscription(() => stateConsumers.delete(consumer));
    },

    subscribeDiagnostics(consumer) {
      diagnosticConsumers.add(consumer);
      return subscription(() => diagnosticConsumers.delete(consumer));
    },
  };
}
