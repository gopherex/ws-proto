package io.gopherex.wsproto

import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import wsproto.transport.v1.Frame

/**
 * A [WsSocketFactory] for tests. It does no networking: it records every frame the client sends and lets the test
 * act as the server on the latest connection. [onConnect] sees each dial before the socket reaches the client and
 * [onSend] each sent frame after it is recorded, both outside any lock of this factory and on the client's thread,
 * so a test opens and answers from its own coroutine, not inline.
 */
class FakeSocketFactory(
    private val onConnect: (FakeSocketFactory) -> Unit = {},
    private val onSend: (Frame) -> Unit = {},
) : WsSocketFactory {
    private val lock = SynchronizedObject()
    private val sent = mutableListOf<Frame>()
    private var listener: WsSocketListener? = null
    private var socketClosed = false
    private var dialed = 0

    /** Every frame the client sent, across connections, in order. */
    val frames: List<Frame> get() = synchronized(lock) { sent.toList() }

    /** Whether the client closed the latest connection. */
    val closed: Boolean get() = synchronized(lock) { socketClosed }

    /** How many connections the client dialed. */
    val connects: Int get() = synchronized(lock) { dialed }

    override fun connect(url: String, headers: Map<String, String>, listener: WsSocketListener): WsSocket {
        synchronized(lock) {
            this.listener = listener
            socketClosed = false
            dialed += 1
        }
        onConnect(this)
        return object : WsSocket {
            override fun send(bytes: ByteArray): Boolean {
                val frame = Frame.ADAPTER.decode(bytes)
                val open = synchronized(lock) {
                    sent.add(frame)
                    !socketClosed
                }
                onSend(frame)
                return open
            }

            override fun close() {
                synchronized(lock) { socketClosed = true }
            }
        }
    }

    /** Opens the latest connection as the server would, negotiating [protocol]. */
    fun open(protocol: String = SUBPROTOCOL) = current().onOpen(protocol)

    /** Delivers a server frame on the latest connection. */
    fun inject(frame: Frame) = current().onMessage(Frame.ADAPTER.encode(frame))

    /** Delivers arbitrary bytes on the latest connection. */
    fun injectRaw(bytes: ByteArray) = current().onMessage(bytes)

    /** Loses the latest connection the way a network failure does. */
    fun drop(cause: Throwable? = null) = current().onFailure(cause)

    private fun current(): WsSocketListener = synchronized(lock) { listener } ?: error("no connection was dialed")
}
