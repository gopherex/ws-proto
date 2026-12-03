package io.gopherex.wsproto

/** Adds the host OTel SDK's W3C headers from the calling coroutine. Explicit trace headers win. */
class TraceContextInterceptor(private val current: suspend () -> Map<String, String>) : Interceptor {
    override suspend fun <I, O> unary(
        request: UnaryRequest<I, O>,
        next: suspend (UnaryRequest<I, O>) -> UnaryResponse<O>,
    ): UnaryResponse<O> = next(request.copy(options = inject(request.options)))

    override suspend fun <I, O> stream(
        request: StreamRequest<I, O>,
        next: suspend (StreamRequest<I, O>) -> StreamResponse<O>,
    ): StreamResponse<O> = next(request.copy(options = inject(request.options)))

    private suspend fun inject(options: CallOptions): CallOptions {
        if (options.headers.keys.any { it.equals("traceparent", ignoreCase = true) }) return options
        val carrier = current()
        val parent = carrier["traceparent"] ?: return options
        val headers = options.headers + ("traceparent" to parent)
        val state = carrier["tracestate"]
        return options.copy(headers = if (state == null) headers else headers + ("tracestate" to state))
    }
}
