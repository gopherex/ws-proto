import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  CODE_UNAVAILABLE,
  FakeSocket,
  Kind,
  WsStatusError,
  WsTransport,
  type WsTransportOptions,
} from "../src/index.js";

const pings = (socket: FakeSocket) => socket.sent.filter((f) => f.kind === Kind.KIND_PING);

/** A reconnecting transport over manually opened fake sockets. */
function harness(extra: Partial<WsTransportOptions> = {}) {
  const sockets: FakeSocket[] = [];
  const transport = new WsTransport("ws://test/rpc", {
    reconnect: true,
    backoff: { initialMs: 10, maxMs: 10 },
    createSocket: () => {
      const socket = new FakeSocket({ autoOpen: false });
      sockets.push(socket);
      return socket;
    },
    ...extra,
  });
  sockets.at(-1)?.open();
  return { sockets, transport };
}

describe("client heartbeat", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(0);
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("pings after the idle period and keeps a connection that answers", () => {
    const socket = new FakeSocket({ autoOpen: false });
    const transport = WsTransport.fromSocket(socket, { heartbeat: { idleMs: 1000, timeoutMs: 300 } });
    socket.open();

    vi.advanceTimersByTime(999);
    expect(pings(socket)).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(pings(socket)).toHaveLength(1);
    expect(pings(socket)[0]!.streamId).toBe(0);

    socket.inject({ streamId: 0, kind: Kind.KIND_PONG });
    vi.advanceTimersByTime(300);
    expect(transport.state.phase).toBe("connected");

    // The answer counts as traffic: the next probe waits another full idle period.
    vi.advanceTimersByTime(699);
    expect(pings(socket)).toHaveLength(1);
    vi.advanceTimersByTime(1);
    expect(pings(socket)).toHaveLength(2);
  });

  it("treats any inbound frame as liveness", () => {
    const socket = new FakeSocket({ autoOpen: false });
    const transport = WsTransport.fromSocket(socket, { heartbeat: { idleMs: 1000, timeoutMs: 300 } });
    socket.open();
    transport.openStream("/s/Streaming");

    vi.advanceTimersByTime(900);
    socket.inject({ streamId: 1, kind: Kind.KIND_MSG, payload: new Uint8Array([1]) });
    vi.advanceTimersByTime(999);
    expect(pings(socket)).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(pings(socket)).toHaveLength(1);
  });

  it("drops a silent peer, fails in-flight streams with UNAVAILABLE and redials", async () => {
    const { sockets, transport } = harness({ heartbeat: { idleMs: 100, timeoutMs: 50 } });
    const stream = transport.openStream("/s/InFlight");

    vi.advanceTimersByTime(100);
    expect(pings(sockets[0]!)).toHaveLength(1);
    vi.advanceTimersByTime(49);
    expect(transport.state.phase).toBe("connected");
    vi.advanceTimersByTime(1);

    await expect(stream.recv()).rejects.toBeInstanceOf(WsStatusError);
    await expect(stream.recv()).rejects.toMatchObject({ code: CODE_UNAVAILABLE });
    expect(sockets[0]!.closedCode).toBeDefined();
    expect(transport.state.phase).toBe("waiting");
    vi.advanceTimersByTime(10);
    expect(sockets).toHaveLength(2);
  });

  it("is off unless configured", () => {
    const socket = new FakeSocket({ autoOpen: false });
    const transport = WsTransport.fromSocket(socket);
    socket.open();

    vi.advanceTimersByTime(3_600_000);
    expect(pings(socket)).toHaveLength(0);
    expect(transport.state.phase).toBe("connected");
  });

  it("refuses a heartbeat without positive intervals", () => {
    expect(
      () => new WsTransport("ws://test/rpc", { heartbeat: { idleMs: 0, timeoutMs: 300 } }),
    ).toThrow(RangeError);
  });
});

describe("forced redial", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("abandons a connected socket, fails its streams and dials at once", async () => {
    const { sockets, transport } = harness();
    const stream = transport.openStream("/s/InFlight");

    transport.reconnectNow();

    await expect(stream.recv()).rejects.toMatchObject({ code: CODE_UNAVAILABLE });
    expect(sockets[0]!.closedCode).toBe(1000);
    expect(sockets).toHaveLength(2);
    expect(transport.state.phase).toBe("connecting");

    // The abandoned socket can no longer move the transport.
    sockets[0]!.onclose?.({ code: 1006, reason: "late close" });
    sockets[0]!.onerror?.({});
    expect(transport.state.phase).toBe("connecting");
    sockets[1]!.open();
    expect(transport.state.phase).toBe("connected");
  });

  it("stays paused and dials on resume", () => {
    const { sockets, transport } = harness();
    transport.pause();

    transport.reconnectNow();

    expect(transport.state.phase).toBe("paused");
    expect(sockets[0]!.closedCode).toBe(1000);
    expect(sockets).toHaveLength(1);
    transport.resume();
    expect(sockets).toHaveLength(2);
  });

  it("is a no-op for a socket the transport does not own", () => {
    const socket = new FakeSocket({ autoOpen: false });
    const transport = WsTransport.fromSocket(socket);
    socket.open();

    transport.reconnectNow();

    expect(socket.closedCode).toBeUndefined();
    expect(transport.state.phase).toBe("connected");
  });
});

describe("server-requested retry delay", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(0);
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("holds a pending redial for at least the delay plus up to 20% jitter", () => {
    const { sockets, transport } = harness();
    sockets[0]!.close(1006, "drop");
    expect(transport.state.phase).toBe("waiting");

    transport.retryAfter(1000);

    const wait = transport.state.retryAt! - Date.now();
    expect(wait).toBeGreaterThanOrEqual(1000);
    expect(wait).toBeLessThanOrEqual(1200);
    vi.advanceTimersByTime(999);
    expect(sockets).toHaveLength(1);
    vi.advanceTimersByTime(201);
    expect(sockets).toHaveLength(2);
  });

  it("applies to the next drop when requested while connected, once", () => {
    const { sockets, transport } = harness();
    transport.retryAfter(1000);

    sockets[0]!.close(1006, "drop");
    vi.advanceTimersByTime(999);
    expect(sockets).toHaveLength(1);
    vi.advanceTimersByTime(201);
    expect(sockets).toHaveLength(2);

    // The hint is consumed: an unrelated later drop follows plain backoff.
    sockets[1]!.open();
    sockets[1]!.close(1006, "drop");
    vi.advanceTimersByTime(10);
    expect(sockets).toHaveLength(3);
  });

  it("does not hold an explicit retryNow", () => {
    const { sockets, transport } = harness();
    sockets[0]!.close(1006, "drop");
    transport.retryAfter(60_000);

    transport.retryNow();

    expect(sockets).toHaveLength(2);
  });

  it("refuses a delay that is not a non-negative finite number", () => {
    const { transport } = harness();
    expect(() => transport.retryAfter(-1)).toThrow(RangeError);
    expect(() => transport.retryAfter(Number.NaN)).toThrow(RangeError);
  });
});
