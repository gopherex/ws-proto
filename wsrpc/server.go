package wsrpc

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"

	"github.com/coder/websocket"
	"google.golang.org/grpc/codes"
)

// Handler runs one server-side RPC stream. Returning an error ends the stream
// with the corresponding status; returning nil ends with codes.OK.
type Handler func(ctx context.Context, stream *Stream) error

// Server is an http.Handler that upgrades to WebSocket and dispatches streams
// to registered handlers keyed by fully-qualified method.
type Server struct {
	cfg      serverConfig
	mu       sync.RWMutex
	handlers map[string]Handler
}

func NewServer(opts ...ServerOption) *Server {
	cfg := defaultServerConfig()
	for _, o := range opts {
		o(&cfg)
	}
	return &Server{cfg: cfg, handlers: make(map[string]Handler)}
}

// Register binds a handler to a method like "/pkg.Service/Method".
func (s *Server) Register(method string, h Handler) {
	s.mu.Lock()
	s.handlers[method] = h
	s.mu.Unlock()
}

// Methods returns the registered methods ("/pkg.Service/Method"), sorted:
// what a host announces the server as, whichever way they were registered.
func (s *Server) Methods() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Sorted(maps.Keys(s.handlers))
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Fail closed on origin policy: an operator must make an explicit choice via
	// WithSameOriginOnly / WithOriginPatterns (restrict) or
	// WithInsecureSkipOriginCheck (allow all). With none of them, every upgrade
	// is rejected rather than silently accepting cross-origin clients (CSRF /
	// cross-site WebSocket hijacking defense). Once configured, websocket.Accept
	// enforces the policy: no Origin header and same-origin requests always pass,
	// any other Origin must match originPatterns.
	if !s.cfg.originConfigured && !s.cfg.insecureSkipOrigin {
		s.cfg.stats.connRejected(r.Context(), statsReasonOriginPolicy)
		http.Error(w, "wsrpc: origin policy not configured (use WithSameOriginOnly, WithOriginPatterns or WithInsecureSkipOriginCheck)", http.StatusForbidden)
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{Subprotocol},
		OriginPatterns:     s.cfg.originPatterns,
		InsecureSkipVerify: s.cfg.insecureSkipOrigin,
		CompressionMode:    s.cfg.compression,
	})
	if err != nil {
		// Includes browser Origin mismatches: websocket.Accept enforces
		// OriginPatterns itself, so a cross-origin page lands here.
		s.cfg.stats.connRejected(r.Context(), statsReasonUpgrade)
		return
	}
	base, sc := withServerConn(r.Context())
	if s.cfg.connContext != nil {
		base = s.cfg.connContext(base, r)
	}
	s.cfg.stats.connOpened(base)
	defer s.cfg.stats.connClosed(base)
	conn := newWSConn(c, s.cfg.readLimit)
	mux := s.newServerMux(base, conn)
	_ = sc.attach(mux) // a failed write shows up as the closed connection below
	mux.startKeepalive(s.cfg.keepalive, s.cfg.keepaliveTimeout)
	awaitEnd(base, mux, sc, func(st *Status) {
		code, reason := websocket.StatusNormalClosure, ""
		if st != nil {
			code, reason = websocket.StatusPolicyViolation, closeReason(st.Message)
		}
		if err := c.Close(code, reason); err != nil {
			_ = c.CloseNow()
		}
	})
}

// newServerMux builds the per-connection server mux that dispatches streams to
// registered handlers (with middleware and the max-streams cap applied). Shared
// by ServeHTTP (WebSocket) and ServeConn (in-memory). The mux keeps ctx's values
// but not its cancellation: awaitEnd turns that into a closed connection, and
// the mux ends when its read loop sees the close.
func (s *Server) newServerMux(ctx context.Context, conn FrameConn) *Mux {
	return newMuxConfig(context.WithoutCancel(ctx), conn, func(stream *Stream) { go s.serveStream(stream) },
		s.cfg.receiveBuffer, s.cfg.initialWindow, s.cfg.maxStreams, s.cfg.stats)
}

// awaitEnd blocks until the connection is over, closing it through closeConn
// when the server ends it: on ctx cancellation (st nil) or CloseWithStatus (st
// set). The close comes first and the mux ends after, when its read loop sees
// it: cancelling the read instead would make the websocket library drop TCP
// without the close frame (the client sees 1006, not the code), and the
// client of a pipe would never learn the connection ended. A mux that ended by
// itself (peer gone, keepalive failure) gets a best-effort close.
func awaitEnd(ctx context.Context, mux *Mux, sc *ServerConn, closeConn func(st *Status)) {
	select {
	case <-mux.ctx.Done():
		closeConn(nil)
		return
	case <-ctx.Done():
		closeConn(nil)
	case <-sc.ended:
		closeConn(mux.endStatus())
	}
	<-mux.ctx.Done()
}

// ServeConn serves a single connection over an existing FrameConn — the
// in-memory analog of serving a WebSocket upgrade. Streams are dispatched to
// registered handlers exactly as in ServeHTTP, but origin policy and subprotocol
// negotiation are skipped: those defend against browser/intermediary attacks
// that have no meaning on a handed-off in-process channel. Keepalive pings are
// skipped too — there is no proxy idle timeout to outlast.
//
// Handlers reach the connection's ServerConn through ServerConnFromContext.
//
// ServeConn blocks until the connection is over: the peer closed conn, or the
// server ended it by cancelling ctx or with ServerConn.CloseWithStatus — both
// close conn, so the client learns it. Pair it with NewPipe and DialConn to run
// a server and client in one process:
//
//	srvEnd, cliEnd := wsrpc.NewPipe()
//	go srv.ServeConn(ctx, srvEnd)
//	cc, _ := wsrpc.DialConn(ctx, cliEnd)
func (s *Server) ServeConn(ctx context.Context, conn FrameConn) {
	ctx, sc := withServerConn(ctx)
	s.cfg.stats.connOpened(ctx)
	defer s.cfg.stats.connClosed(ctx)
	mux := s.newServerMux(ctx, conn)
	_ = sc.attach(mux) // a failed write shows up as the closed connection below
	awaitEnd(ctx, mux, sc, func(*Status) { _ = conn.Close() })
}

func (s *Server) serveStream(stream *Stream) {
	defer stream.mux.remove(stream.id)
	if stream.deadlineCancel != nil {
		defer stream.deadlineCancel()
	}
	// Recover panics from handlers, middleware, or gRPC interceptors so one bad
	// RPC ends with codes.Internal instead of taking down the whole process.
	defer func() {
		if r := recover(); r != nil {
			_ = stream.end(&Status{Code: codes.Internal, Message: fmt.Sprintf("wsrpc: panic: %v", r)}, nil)
		}
	}()
	s.mu.RLock()
	h := s.handlers[stream.method]
	s.mu.RUnlock()
	if h == nil {
		h = s.cfg.unknownHandler
	} else {
		stream.observeRegisteredMethod()
	}
	if h == nil {
		_ = stream.end(&Status{Code: codes.Unimplemented, Message: "unknown method " + stream.method}, nil)
		return
	}
	h = chain(h, s.cfg.middleware)
	s.cfg.stats.streamStarted(stream.ctx, stream.method)
	err := h(stream.ctx, stream)
	st := FromError(err)
	if st == nil {
		st = &Status{Code: codes.OK}
	}
	s.cfg.stats.streamEnded(stream.ctx, stream.method, st.Code)
	_ = stream.end(st, stream.takeTrailer())
}
