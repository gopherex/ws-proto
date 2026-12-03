import Testing
@testable import WsProto

@Test("Open metadata uses host trace context only if the caller did not provide it")
func traceMetadata() async throws {
  let injector = TraceContextInterceptor {
    ["traceparent": "automatic", "tracestate": "vendor=test", "baggage": "omitted"]
  }
  let messages = MessageSequence { .init { nil } }
  let next: RPCHandler = { request in
    RPCResponse(messages: request.messages, headers: { request.options.headers }, trailers: { [:] }, cancel: {})
  }
  var request = RPCRequest(method: "/test/Call", kind: .unary, options: .init(), messages: messages)
  let automatic = try await injector.intercept(request, next: next)
  #expect(await automatic.headers() == ["traceparent": "automatic", "tracestate": "vendor=test"])
  let explicit = ["TraceParent": "explicit", "tracestate": "vendor=explicit"]
  request.options.headers = explicit
  let overridden = try await injector.intercept(request, next: next)
  #expect(await overridden.headers() == explicit)
}
