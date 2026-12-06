import { context, propagation, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import type { Message } from "@bufbuild/protobuf";
import type { Span, Tracer } from "@opentelemetry/api";
import { route } from "./interceptor.js";
import type { Interceptor, MethodInfo, StreamResponse, UnaryResponse } from "./interceptor.js";
import { CODE_CANCELLED, CODE_OK, WsStatusError } from "./status.js";

const INSTRUMENTATION_SCOPE = "github.com/gopherex/ws-proto-transport";
/** gRPC-style UNKNOWN: the call failed without a wire status (a broken stream, an undecodable message). */
const CODE_UNKNOWN = 2;

/** endedWith reads the status an RPC ended with. */
function endedWith(error: unknown, completed: boolean): number {
  if (error instanceof WsStatusError) {
    return error.code;
  }
  if (error !== undefined) {
    return CODE_UNKNOWN;
  }
  return completed ? CODE_OK : CODE_CANCELLED;
}

/** finish closes the span with the call's wire status. */
function finish(span: Span, error: unknown, completed: boolean): void {
  const code = endedWith(error, completed);
  span.setAttribute("rpc.status_code", code);
  if (code !== CODE_OK && code !== CODE_CANCELLED) {
    span.setStatus({ code: SpanStatusCode.ERROR, message: error instanceof Error ? error.message : undefined });
  }
  span.end();
}

/** putTraceContext writes the RPC span's W3C context into the OPEN headers unless the caller set its own. */
function putTraceContext(span: Span, header: Record<string, string>): void {
  if (Object.keys(header).some((name) => name.toLowerCase() === "traceparent")) {
    return;
  }
  propagation.inject(trace.setSpan(context.active(), span), header);
}

/**
 * tracingInterceptor opens one CLIENT span per RPC, named by its route and
 * attributed with rpc.system, rpc.service and rpc.method, and carries the span's
 * W3C context on OPEN so the server's span continues the client's. The span
 * ends when the call settles: a unary call with its result, a streaming call
 * when the response iteration completes, fails, or is left early (CANCELLED).
 * Any status other than OK or CANCELLED marks the span as an error.
 *
 * Uses the globally registered propagator, as the transport itself does.
 */
export function tracingInterceptor(tracer: Tracer = trace.getTracer(INSTRUMENTATION_SCOPE)): Interceptor {
  const start = (method: MethodInfo, header: Record<string, string>): Span => {
    const span = tracer.startSpan(route(method), {
      kind: SpanKind.CLIENT,
      attributes: { "rpc.system": "ws-proto", "rpc.service": method.typeName, "rpc.method": method.name },
    });
    putTraceContext(span, header);
    return span;
  };

  return (next) => async (req) => {
    const span = start(req.method, req.header);
    const traced = () => context.with(trace.setSpan(context.active(), span), () => next(req));
    if (req.stream) {
      const response = (await traced()) as StreamResponse;
      return { ...response, message: tracedMessages(response.message, span) };
    }

    try {
      const response = (await traced()) as UnaryResponse;
      finish(span, undefined, true);
      return response;
    } catch (error) {
      finish(span, error, false);
      throw error;
    }
  };
}

/** tracedMessages yields the response unchanged and closes the span when the iteration settles. */
async function* tracedMessages(source: AsyncIterable<Message>, span: Span): AsyncIterable<Message> {
  let completed = false;
  try {
    for await (const item of source) {
      yield item;
    }
    completed = true;
  } finally {
    finish(span, undefined, completed);
  }
}
