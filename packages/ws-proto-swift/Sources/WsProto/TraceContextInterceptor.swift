/// Adds the host OTel SDK's W3C headers from the calling task. Explicit trace headers win.
public struct TraceContextInterceptor: ClientInterceptor {
  private let current: @Sendable () async -> [String: String]

  public init(_ current: @escaping @Sendable () async -> [String: String]) {
    self.current = current
  }

  public func intercept(_ request: RPCRequest, next: @escaping RPCHandler) async throws -> RPCResponse {
    if request.options.headers.keys.contains(where: { $0.lowercased() == "traceparent" }) {
      return try await next(request)
    }
    let carrier = await current()
    guard let parent = carrier["traceparent"] else { return try await next(request) }
    var request = request
    request.options.headers["traceparent"] = parent
    if let state = carrier["tracestate"] { request.options.headers["tracestate"] = state }
    return try await next(request)
  }
}
