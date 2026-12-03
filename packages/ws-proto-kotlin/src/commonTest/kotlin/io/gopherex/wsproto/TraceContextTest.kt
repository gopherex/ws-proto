package io.gopherex.wsproto

import com.squareup.wire.ProtoAdapter
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlinx.coroutines.test.runTest

class TraceContextTest {
    @Test
    fun `injects platform trace headers and preserves explicit context`() = runTest {
        val interceptor = TraceContextInterceptor {
            mapOf("traceparent" to "automatic", "tracestate" to "vendor=test", "baggage" to "omitted")
        }
        val method = MethodInfo("test.Service", "Unary", MethodKind.UNARY, ProtoAdapter.STRING, ProtoAdapter.STRING)
        val request = UnaryRequest(method, "request", CallOptions())
        suspend fun headers(request: UnaryRequest<String, String>): Map<String, String> =
            interceptor.unary(request) { UnaryResponse(it.message, it.options.headers, emptyMap()) }.header
        assertEquals(mapOf("traceparent" to "automatic", "tracestate" to "vendor=test"), headers(request))
        val explicit = mapOf("TraceParent" to "explicit", "tracestate" to "vendor=explicit")
        assertEquals(explicit, headers(request.copy(options = CallOptions(headers = explicit))))
    }
}
