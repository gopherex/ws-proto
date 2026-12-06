import { expect, describe, it, afterEach, beforeEach } from "vitest";
import { AsyncLocalStorage } from "node:async_hooks";
import { create } from "@bufbuild/protobuf";
import {
  context,
  propagation,
  SpanKind,
  SpanStatusCode,
  ROOT_CONTEXT,
  trace,
} from "@opentelemetry/api";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import type {
  Attributes,
  ContextManager,
  Context,
  Exception,
  Link,
  Span,
  SpanContext,
  SpanOptions,
  SpanStatus,
  TimeInput,
  Tracer,
} from "@opentelemetry/api";
import { FakeSocket, Kind, WsTransport, tracingInterceptor } from "../src/index.js";
import type { MethodInfo } from "../src/index.js";
import { StatusSchema } from "../src/gen/transport_pb.js";

const tick = () => new Promise<void>((r) => setTimeout(r, 0));

/** The context propagation a host gets from the SDK's AsyncLocalStorage manager. */
class AlsContextManager implements ContextManager {
  private readonly storage = new AsyncLocalStorage<Context>();

  active(): Context {
    return this.storage.getStore() ?? ROOT_CONTEXT;
  }
  with<A extends unknown[], R>(
    ctx: Context,
    fn: (...args: A) => R,
    thisArg?: ThisParameterType<typeof fn>,
  ): R {
    const callback = thisArg === undefined ? fn : fn.bind(thisArg);
    return this.storage.run(ctx, callback);
  }
  enable(): this {
    return this;
  }
  disable(): this {
    this.storage.disable();
    return this;
  }
}

/** A tracer that records the spans it started instead of exporting them. */
class RecordingTracer implements Tracer {
  readonly spans: RecordedSpan[] = [];

  startSpan(name: string, options?: SpanOptions): Span {
    // The SDK parents a new span on the active context unless told otherwise.
    const resolved = { ...options, context: options?.context ?? context.active() };
    const span = new RecordedSpan(name, resolved, this.spans.length + 1);
    this.spans.push(span);
    return span;
  }

  startActiveSpan<F extends (span: Span) => unknown>(name: string, fn: F): ReturnType<F>;
  startActiveSpan<F extends (span: Span) => unknown>(
    name: string,
    options: SpanOptions,
    fn: F,
  ): ReturnType<F>;
  startActiveSpan<F extends (span: Span) => unknown>(
    name: string,
    options: SpanOptions,
    ctx: Context,
    fn: F,
  ): ReturnType<F>;
  startActiveSpan(name: string, ...rest: unknown[]): unknown {
    const callback = rest.find((part): part is (span: Span) => unknown => typeof part === "function");
    if (callback === undefined) {
      throw new Error("startActiveSpan needs a callback");
    }
    return callback(this.startSpan(name));
  }
}

class RecordedSpan implements Span {
  readonly context: SpanContext;
  readonly attributes: Record<string, string | number | boolean> = {};
  status: SpanStatus = { code: SpanStatusCode.UNSET };
  ended = 0;

  constructor(
    readonly name: string,
    readonly options: SpanOptions | undefined,
    id: number,
  ) {
    for (const [key, value] of Object.entries(options?.attributes ?? {})) {
      if (value !== undefined) {
        this.setAttribute(key, value);
      }
    }
    this.context = {
      traceId: "0af7651916cd43dd8448eb211c80319c",
      spanId: id.toString(16).padStart(16, "0"),
      traceFlags: 1,
    };
  }

  spanContext(): SpanContext {
    return this.context;
  }
  setAttribute(key: string, value: unknown): this {
    this.attributes[key] = value as string | number | boolean;
    return this;
  }
  setAttributes(attributes: Attributes): this {
    for (const [key, value] of Object.entries(attributes)) {
      if (value !== undefined) {
        this.setAttribute(key, value);
      }
    }
    return this;
  }
  addEvent(): this {
    return this;
  }
  setStatus(status: SpanStatus): this {
    this.status = status;
    return this;
  }
  updateName(): this {
    return this;
  }
  end(): void {
    this.ended += 1;
  }
  isRecording(): boolean {
    return this.ended === 0;
  }
  recordException(_exception: Exception, _time?: TimeInput): void {}
  addLink(_link: Link): void {}
}

const echoMethod: MethodInfo = {
  typeName: "test.Svc",
  name: "Echo",
  kind: "unary",
  input: StatusSchema,
  output: StatusSchema,
};
const feedMethod: MethodInfo = {
  typeName: "test.Svc",
  name: "Feed",
  kind: "server_streaming",
  input: StatusSchema,
  output: StatusSchema,
};

describe("tracing interceptor", () => {
  let tracer: RecordingTracer;

  beforeEach(() => {
    tracer = new RecordingTracer();
    context.setGlobalContextManager(new AlsContextManager());
    propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  });
  afterEach(() => {
    propagation.disable();
    context.disable();
  });

  function connected() {
    const socket = new FakeSocket();
    const transport = WsTransport.fromSocket(socket, { interceptors: [tracingInterceptor(tracer)] });
    return { socket, transport };
  }

  it("opens a client span per RPC and puts its W3C context on OPEN", async () => {
    const { socket, transport } = connected();
    const call = transport.unary(echoMethod, create(StatusSchema, { code: 1 }));
    await tick();

    const span = tracer.spans[0]!;
    expect(tracer.spans).toHaveLength(1);
    expect(span.name).toBe("/test.Svc/Echo");
    expect(span.options?.kind).toBe(SpanKind.CLIENT);
    expect(span.attributes).toEqual({
      "rpc.system": "ws-proto",
      "rpc.service": "test.Svc",
      "rpc.method": "Echo",
    });
    expect(socket.sent.find((f) => f.kind === Kind.KIND_OPEN)?.headers.traceparent).toBe(
      `00-${span.context.traceId}-${span.context.spanId}-01`,
    );
    expect(span.ended).toBe(0);

    socket.inject({ streamId: 1, kind: Kind.KIND_MSG, payload: new Uint8Array(0) });
    socket.inject({ streamId: 1, kind: Kind.KIND_END, status: { code: 0 } });
    await call;

    expect(span.ended).toBe(1);
    expect(span.attributes["rpc.status_code"]).toBe(0);
    expect(span.status.code).toBe(SpanStatusCode.UNSET);
  });

  it("marks a refused call as an error with its status code", async () => {
    const { socket, transport } = connected();
    const call = transport.unary(echoMethod, create(StatusSchema, {}));
    await tick();

    socket.inject({ streamId: 1, kind: Kind.KIND_END, status: { code: 5, message: "no such row" } });
    await expect(call).rejects.toMatchObject({ code: 5 });

    const span = tracer.spans[0]!;
    expect(span.ended).toBe(1);
    expect(span.attributes["rpc.status_code"]).toBe(5);
    expect(span.status.code).toBe(SpanStatusCode.ERROR);
    expect(span.status.message).toBe("no such row");
  });

  it("ends a streaming span when the response iteration settles", async () => {
    const { socket, transport } = connected();
    async function* requests() {
      yield create(StatusSchema, { code: 1 });
    }
    const response = await transport.stream(feedMethod, requests());
    const span = tracer.spans[0]!;
    expect(span.name).toBe("/test.Svc/Feed");

    socket.inject({ streamId: 1, kind: Kind.KIND_MSG, payload: new Uint8Array(0) });
    socket.inject({ streamId: 1, kind: Kind.KIND_END, status: { code: 0 } });
    for await (const _message of response.message) {
      // drain
    }

    expect(span.ended).toBe(1);
    expect(span.attributes["rpc.status_code"]).toBe(0);
  });

  it("records a response the caller stops reading as cancelled, not failed", async () => {
    const { socket, transport } = connected();
    async function* requests() {
      yield create(StatusSchema, { code: 1 });
    }
    const response = await transport.stream(feedMethod, requests());
    socket.inject({ streamId: 1, kind: Kind.KIND_MSG, payload: new Uint8Array(0) });
    for await (const _message of response.message) {
      break;
    }

    const span = tracer.spans[0]!;
    expect(span.ended).toBe(1);
    expect(span.attributes["rpc.status_code"]).toBe(1);
    expect(span.status.code).toBe(SpanStatusCode.UNSET);
  });

  it("makes the RPC span a child of the active context's span", async () => {
    const { socket, transport } = connected();
    const parent = tracer.startSpan("kernel");

    context.with(trace.setSpan(context.active(), parent), () => {
      void transport.unary(echoMethod, create(StatusSchema, {})).catch(() => {});
    });
    socket.close();

    const call = tracer.spans[1]!;
    expect(trace.getSpan(call.options?.context ?? context.active())?.spanContext().spanId).toBe(
      parent.spanContext().spanId,
    );
  });

  it("leaves a traceparent the caller supplied alone", async () => {
    const { socket, transport } = connected();
    const supplied = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    const call = transport.unary(echoMethod, create(StatusSchema, {}), { headers: { traceparent: supplied } });
    await tick();

    expect(socket.sent.find((f) => f.kind === Kind.KIND_OPEN)?.headers.traceparent).toBe(supplied);
    socket.close();
    await expect(call).rejects.toThrow();
  });
});
