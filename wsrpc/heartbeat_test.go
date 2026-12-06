package wsrpc_test

import (
	"context"
	"testing"

	"github.com/gopherex/ws-proto/transport"
	"github.com/gopherex/ws-proto/wsrpc"
	"github.com/stretchr/testify/require"
)

// A browser cannot see WebSocket ping frames, so clients probe liveness with an
// application PING on stream 0; the server answers PONG without touching a stream.
func TestServerAnswersApplicationPing(t *testing.T) {
	t.Parallel()

	srvEnd, cliEnd := wsrpc.NewPipe()
	server := wsrpc.NewServer(wsrpc.WithSameOriginOnly())
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeConn(context.Background(), srvEnd)
	}()
	t.Cleanup(func() { _ = cliEnd.Close(); <-done })

	require.NoError(t, cliEnd.WriteFrame(context.Background(), &transport.Frame{Kind: transport.Kind_KIND_PING}))
	pong, err := cliEnd.ReadFrame(context.Background())
	require.NoError(t, err)
	require.Equal(t, transport.Kind_KIND_PONG, pong.Kind)
	require.Equal(t, uint32(0), pong.StreamId)
}
