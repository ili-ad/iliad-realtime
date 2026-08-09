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

  const emitDiagnostic = (diagnostic: RealtimeDiagnostic) => {
    for (const consumer of diagnosticConsumers) {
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
    for (const consumer of stateConsumers) {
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
    emitDiagnostic(diagnostic);
    setState("degraded");
  };

  const openSocket = (nextCredential: string, expectedLifecycle: number) => {
    if (!current(expectedLifecycle)) return;
    const nextGeneration = generation + 1;
    generation = nextGeneration;
    emitDiagnostic({ type: "connecting", generation: nextGeneration });
    let nextSocket: RealtimeSocket;
    try {
      nextSocket = options.createSocket({
        credential: nextCredential,
        generation: nextGeneration,
      });
    } catch {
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

    nextSocket.onopen = () => {
      if (!current(expectedLifecycle, nextGeneration) || socket !== nextSocket)
        return;
      reconnectAttempts = 0;
      setState("connected");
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
      if (decoded === null) {
        emitDiagnostic({ type: "event_rejected", generation: nextGeneration });
        return;
      }
      for (const consumer of eventConsumers) {
        try {
          consumer(decoded);
        } catch {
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
      socket = null;
      detachSocket(nextSocket);
      emitDiagnostic({
        type: "closed",
        generation: nextGeneration,
        closeCode: closeEvent.code,
      });
      let shouldReconnect = closeEvent.code !== 1000;
      try {
        shouldReconnect =
          options.shouldReconnect?.(closeEvent) ?? shouldReconnect;
      } catch {
        degrade({ type: "socket_error", generation: nextGeneration });
        return;
      }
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
      const delayMs = reconnectDelay(reconnectAttempts);
      emitDiagnostic({
        type: "reconnect_scheduled",
        attempt: reconnectAttempts,
        delayMs,
      });
      reconnectTimer = setTimeout(() => {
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
    const attempt = reconnectAttempts;
    let nextCredential = credential;
    let shouldRefresh = false;
    try {
      shouldRefresh = options.shouldRefreshCredential?.(closeEvent) ?? false;
    } catch {
      degrade({ type: "credential_acquisition_failed", attempt });
      return;
    }
    if (shouldRefresh) {
      emitDiagnostic({ type: "credential_refresh_requested", attempt });
      try {
        nextCredential =
          await (options.credentialProvider.refreshCredential?.() ??
            options.credentialProvider.getCredential());
      } catch {
        if (current(expectedLifecycle)) {
          degrade({ type: "credential_acquisition_failed", attempt });
        }
        return;
      }
    }
    if (!current(expectedLifecycle)) return;
    if (nextCredential === null) {
      try {
        nextCredential = await options.credentialProvider.getCredential();
      } catch {
        if (current(expectedLifecycle)) {
          degrade({ type: "credential_acquisition_failed", attempt });
        }
        return;
      }
    }
    if (!current(expectedLifecycle)) return;
    credential = nextCredential;
    emitDiagnostic({ type: "resync_started", attempt });
    try {
      await options.resync({ attempt, closeCode: closeEvent.code });
    } catch {
      if (current(expectedLifecycle)) {
        degrade({ type: "resync_failed", attempt });
      }
      return;
    }
    if (!current(expectedLifecycle)) return;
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
      detachSocket(activeSocket);
      if (activeSocket) {
        try {
          activeSocket.close(1000, "client_shutdown");
        } catch {
          // Cleanup remains complete when a transport cannot close again.
        }
      }
      setState("disconnected");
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
