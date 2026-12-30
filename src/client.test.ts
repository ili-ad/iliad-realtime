import { afterEach, describe, expect, it, vi } from "vitest";

import { createRealtimeClient } from "./client";
import type {
  RealtimeClientOptions,
  RealtimeConnectionState,
  RealtimeDiagnostic,
  RealtimeSocket,
  RealtimeSocketCloseEvent,
  RealtimeSocketMessageEvent,
} from "./types";

type TestEvent = { value: string };

class FakeSocket implements RealtimeSocket {
  onopen: (() => void) | null = null;
  onmessage: ((event: RealtimeSocketMessageEvent) => void) | null = null;
  onerror: (() => void) | null = null;
  onclose: ((event: RealtimeSocketCloseEvent) => void) | null = null;
  close = vi.fn();

  open() {
    this.onopen?.();
  }

  message(data: unknown) {
    this.onmessage?.({ data });
  }

  fail() {
    this.onerror?.();
  }

  disconnect(code = 1006) {
    this.onclose?.({ code });
  }
}

function harness(overrides: Partial<RealtimeClientOptions<TestEvent>> = {}) {
  const sockets: FakeSocket[] = [];
  const socketCredentials: string[] = [];
  const states: RealtimeConnectionState[] = [];
  const diagnostics: RealtimeDiagnostic[] = [];
  const events: TestEvent[] = [];
  const getCredential = vi.fn(async () => "initial-secret");
  const refreshCredential = vi.fn(async () => "refreshed-secret");
  const resync = vi.fn(async () => undefined);
  const createSocket = vi.fn(({ credential }: { credential: string }) => {
    const socket = new FakeSocket();
    sockets.push(socket);
    socketCredentials.push(credential);
    return socket;
  });
  const options: RealtimeClientOptions<TestEvent> = {
    credentialProvider: { getCredential, refreshCredential },
    createSocket,
    decodeEvent: (raw) => {
      if (
        !raw ||
        typeof raw !== "object" ||
        typeof (raw as TestEvent).value !== "string"
      ) {
        return null;
      }
      return raw as TestEvent;
    },
    resync,
    reconnect: {
      maxAttempts: 3,
      initialDelayMs: 100,
      maximumDelayMs: 400,
      multiplier: 2,
      jitterRatio: 0,
    },
    shouldRefreshCredential: (event) => event.code === 4401,
    ...overrides,
  };
  const client = createRealtimeClient(options);
  client.subscribeState((state) => states.push(state));
  client.subscribeDiagnostics((event) => diagnostics.push(event));
  client.subscribe((event) => events.push(event));
  return {
    client,
    createSocket,
    diagnostics,
    events,
    getCredential,
    refreshCredential,
    resync,
    socketCredentials,
    sockets,
    states,
  };
}

afterEach(() => {
  vi.useRealTimers();
});

describe("createRealtimeClient", () => {
  it("connects with normalized disconnected → connecting → connected state", async () => {
    const runtime = harness();
    expect(runtime.client.state()).toBe("disconnected");

    await runtime.client.start();
    expect(runtime.sockets).toHaveLength(1);
    runtime.sockets[0].open();

    expect(runtime.states).toEqual(["disconnected", "connecting", "connected"]);
    expect(runtime.client.state()).toBe("connected");
    expect(runtime.socketCredentials).toEqual(["initial-secret"]);
  });

  it("reconnects after an abnormal close and resyncs before the new socket", async () => {
    vi.useFakeTimers();
    const order: string[] = [];
    const runtime = harness({
      createSocket: ({ generation }) => {
        order.push(`socket:${generation}`);
        const socket = new FakeSocket();
        runtime.sockets.push(socket);
        return socket;
      },
      resync: async () => {
        order.push("resync");
      },
    });
    await runtime.client.start();
    runtime.sockets[0].open();
    runtime.sockets[0].disconnect();
    expect(runtime.client.state()).toBe("reconnecting");

    await vi.advanceTimersByTimeAsync(100);
    expect(order).toEqual(["socket:1", "resync", "socket:2"]);
    runtime.sockets[1].open();

    expect(runtime.client.state()).toBe("connected");
    expect(runtime.states).toContain("reconnecting");
  });

  it("does not reconnect after a normal close or intentional shutdown", async () => {
    vi.useFakeTimers();
    const normal = harness();
    await normal.client.start();
    normal.sockets[0].open();
    normal.sockets[0].disconnect(1000);
    await vi.runAllTimersAsync();
    expect(normal.sockets).toHaveLength(1);
    expect(normal.client.state()).toBe("disconnected");

    const stopped = harness();
    await stopped.client.start();
    stopped.sockets[0].open();
    stopped.client.stop();
    await vi.runAllTimersAsync();
    expect(stopped.sockets).toHaveLength(1);
    expect(stopped.client.state()).toBe("disconnected");
  });

  it("uses bounded exponential backoff and enters degraded after exhaustion", async () => {
    vi.useFakeTimers();
    const runtime = harness({
      reconnect: {
        maxAttempts: 3,
        initialDelayMs: 100,
        maximumDelayMs: 250,
        multiplier: 2,
        jitterRatio: 0,
      },
    });
    await runtime.client.start();
    runtime.sockets[0].disconnect();
    await vi.advanceTimersByTimeAsync(100);
    runtime.sockets[1].disconnect();
    await vi.advanceTimersByTimeAsync(200);
    runtime.sockets[2].disconnect();
    await vi.advanceTimersByTimeAsync(250);
    runtime.sockets[3].disconnect();

    expect(
      runtime.diagnostics
        .filter((event) => event.type === "reconnect_scheduled")
        .map((event) => event.type === "reconnect_scheduled" && event.delayMs),
    ).toEqual([100, 200, 250]);
    expect(runtime.client.state()).toBe("degraded");
    expect(runtime.diagnostics).toContainEqual({
      type: "reconnect_exhausted",
      attempts: 3,
    });
  });

  it("refreshes only for configured authentication closes", async () => {
    vi.useFakeTimers();
    const runtime = harness();
    await runtime.client.start();
    runtime.sockets[0].disconnect(1006);
    await vi.advanceTimersByTimeAsync(100);
    expect(runtime.refreshCredential).not.toHaveBeenCalled();
    expect(runtime.socketCredentials).toEqual([
      "initial-secret",
      "initial-secret",
    ]);

    runtime.sockets[1].disconnect(4401);
    await vi.advanceTimersByTimeAsync(200);
    expect(runtime.refreshCredential).toHaveBeenCalledTimes(1);
    expect(runtime.socketCredentials.at(-1)).toBe("refreshed-secret");
    expect(runtime.diagnostics).toContainEqual({
      type: "credential_refresh_requested",
      attempt: 2,
    });
  });

  it("does not fabricate or fall back to a credential after refresh fails", async () => {
    vi.useFakeTimers();
    const getCredential = vi.fn(async () => "initial-secret");
    const runtime = harness({
      credentialProvider: {
        getCredential,
        refreshCredential: vi.fn(async () => {
          throw new Error("refresh rejected");
        }),
      },
    });
    await runtime.client.start();
    runtime.sockets[0].open();
    runtime.sockets[0].disconnect(4401);
    await vi.advanceTimersByTimeAsync(100);

    expect(getCredential).toHaveBeenCalledTimes(1);
    expect(runtime.sockets).toHaveLength(1);
    expect(runtime.client.state()).toBe("degraded");
    expect(runtime.diagnostics).toContainEqual({
      type: "credential_acquisition_failed",
      attempt: 1,
    });
  });

  it("never makes a replacement socket authoritative before resync completes", async () => {
    vi.useFakeTimers();
    let finishResync: (() => void) | undefined;
    const runtime = harness({
      resync: () =>
        new Promise<void>((resolve) => {
          finishResync = resolve;
        }),
    });
    await runtime.client.start();
    runtime.sockets[0].open();
    runtime.sockets[0].disconnect();
    await vi.advanceTimersByTimeAsync(100);
    expect(runtime.sockets).toHaveLength(1);
    expect(runtime.client.state()).toBe("reconnecting");

    finishResync?.();
    await Promise.resolve();
    expect(runtime.sockets).toHaveLength(2);
  });

  it("reports resync failure as degraded without opening a replacement socket", async () => {
    vi.useFakeTimers();
    const runtime = harness({
      resync: vi.fn(async () => {
        throw new Error("private application detail");
      }),
    });
    await runtime.client.start();
    runtime.sockets[0].open();
    runtime.sockets[0].disconnect();
    await vi.advanceTimersByTimeAsync(100);

    expect(runtime.sockets).toHaveLength(1);
    expect(runtime.client.state()).toBe("degraded");
    expect(runtime.diagnostics).toContainEqual({
      type: "resync_failed",
      attempt: 1,
    });
  });

  it("generation-fences callbacks retained from an obsolete socket", async () => {
    vi.useFakeTimers();
    const runtime = harness();
    await runtime.client.start();
    runtime.sockets[0].open();
    const staleMessage = runtime.sockets[0].onmessage;
    const staleOpen = runtime.sockets[0].onopen;
    runtime.sockets[0].disconnect();
    await vi.advanceTimersByTimeAsync(100);
    runtime.sockets[1].open();

    staleMessage?.({ data: { value: "stale" } });
    staleOpen?.();
    runtime.sockets[1].message({ value: "current" });

    expect(runtime.events).toEqual([{ value: "current" }]);
    expect(runtime.client.state()).toBe("connected");
  });

  it("rejects malformed events without disrupting later event delivery", async () => {
    const runtime = harness({
      decodeEvent: (raw) => {
        if (raw === "throw") throw new Error("malformed");
        return raw && typeof raw === "object" && "value" in raw
          ? (raw as TestEvent)
          : null;
      },
    });
    await runtime.client.start();
    runtime.sockets[0].open();
    runtime.sockets[0].message("throw");
    runtime.sockets[0].message("invalid");
    runtime.sockets[0].message({ value: "valid" });

    expect(runtime.events).toEqual([{ value: "valid" }]);
    expect(runtime.client.state()).toBe("connected");
    expect(
      runtime.diagnostics.filter((event) => event.type === "event_rejected"),
    ).toHaveLength(2);
  });

  it("cleanup cancels reconnect timers and closes the active socket", async () => {
    vi.useFakeTimers();
    const waiting = harness();
    await waiting.client.start();
    waiting.sockets[0].disconnect();
    waiting.client.stop();
    await vi.runAllTimersAsync();
    expect(waiting.sockets).toHaveLength(1);

    const connected = harness();
    await connected.client.start();
    connected.sockets[0].open();
    connected.client.stop();
    expect(connected.sockets[0].close).toHaveBeenCalledWith(
      1000,
      "client_shutdown",
    );
  });

  it("allows no asynchronous socket callback after teardown", async () => {
    vi.useFakeTimers();
    const runtime = harness();
    await runtime.client.start();
    runtime.sockets[0].open();
    const staleMessage = runtime.sockets[0].onmessage;
    const staleClose = runtime.sockets[0].onclose;
    runtime.client.stop();
    const statesAfterStop = [...runtime.states];
    const diagnosticsAfterStop = [...runtime.diagnostics];

    staleMessage?.({ data: { value: "late" } });
    staleClose?.({ code: 1006 });
    await vi.runAllTimersAsync();

    expect(runtime.events).toEqual([]);
    expect(runtime.states).toEqual(statesAfterStop);
    expect(runtime.diagnostics).toEqual(diagnosticsAfterStop);
  });

  it("keeps credential values out of every diagnostic", async () => {
    vi.useFakeTimers();
    const secret = "header.payload.signature-sensitive-value";
    const runtime = harness({
      credentialProvider: {
        getCredential: async () => secret,
        refreshCredential: async () => `${secret}-refreshed`,
      },
    });
    await runtime.client.start();
    runtime.sockets[0].open();
    runtime.sockets[0].fail();
    runtime.sockets[0].disconnect(4401);
    await vi.runAllTimersAsync();

    expect(JSON.stringify(runtime.diagnostics)).not.toContain(secret);
  });
});

describe("lifecycle boundaries", () => {
  it("does not fetch a credential if a state observer stops startup", async () => {
    const r = harness();
    r.client.subscribeState((s) => {
      if (s === "connecting") r.client.stop();
    });
    await r.client.start();
    expect(r.getCredential).not.toHaveBeenCalled();
    expect(r.client.state()).toBe("disconnected");
  });

  it.each([
    "connecting",
    "credential_refresh_requested",
    "resync_started",
    "reconnect_scheduled",
  ] as const)("honors stop during %s", async (type) => {
    vi.useFakeTimers();
    const r = harness();
    r.client.subscribeDiagnostics((d) => {
      if (d.type === type) r.client.stop();
    });
    await r.client.start();
    r.sockets[0]?.disconnect(4401);
    if (type === "reconnect_scheduled") expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(100);
    expect(r.createSocket).toHaveBeenCalledTimes(type === "connecting" ? 0 : 1);
    if (type === "credential_refresh_requested")
      expect(r.refreshCredential).not.toHaveBeenCalled();
    expect(r.resync).not.toHaveBeenCalled();
    expect(r.client.state()).toBe("disconnected");
  });

  it("does not deliver after decode stops and restarts", async () => {
    const r = harness({
      decodeEvent: () => {
        r.client.stop();
        void r.client.start();
        return { value: "stale" };
      },
    });
    await r.client.start();
    r.sockets[0].message({});
    expect(r.events).toEqual([]);
    await Promise.resolve();
    expect(r.sockets).toHaveLength(2);
  });

  it("stops dispatch to later subscribers after shutdown", async () => {
    const r = harness();
    const later = vi.fn();
    r.client.subscribe(() => r.client.stop());
    r.client.subscribe(later);
    await r.client.start();
    r.sockets[0].message({ value: "one" });
    expect(later).not.toHaveBeenCalled();
  });

  it("counts short opens until exhaustion, resetting only after a stable connection", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    const r = harness({ reconnect: { maxAttempts: 1, initialDelayMs: 100 } });
    await r.client.start();
    r.sockets[0].open();
    r.sockets[0].disconnect();
    await vi.advanceTimersByTimeAsync(100);
    r.sockets[1].open();
    await vi.advanceTimersByTimeAsync(30000);
    r.sockets[1].disconnect();
    await vi.advanceTimersByTimeAsync(100);
    r.sockets[2].open();
    r.sockets[2].disconnect();
    await vi.advanceTimersByTimeAsync(1000);
    expect(r.sockets).toHaveLength(3);
    expect(r.resync).toHaveBeenCalledTimes(2);
    expect(r.client.state()).toBe("degraded");
  });
});
