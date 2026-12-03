package wsrpc

import (
	"context"
	"io"
	"testing"
)

func BenchmarkUnaryOnPipe(b *testing.B) {
	const method = "/bench.Service/Unary"
	server := NewServer()
	server.Register(method, func(_ context.Context, stream *Stream) error {
		payload, err := stream.RecvRaw()
		if err != nil {
			return err
		}
		return stream.SendRaw(payload)
	})
	srv, cli := NewPipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeConn(b.Context(), srv)
	}()
	client, err := DialConn(b.Context(), cli)
	if err != nil {
		_ = cli.Close()
		<-done
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_ = client.Close()
		<-done
	})
	payload := []byte("benchmark")
	b.ReportAllocs()
	for b.Loop() {
		stream, err := client.NewStream(b.Context(), method, nil)
		if err != nil {
			b.Fatal(err)
		}
		if err := stream.SendRaw(payload); err != nil {
			b.Fatal(err)
		}
		if err := stream.CloseSend(); err != nil {
			b.Fatal(err)
		}
		if _, err := stream.RecvRaw(); err != nil {
			b.Fatal(err)
		}
		if _, err := stream.RecvRaw(); err != io.EOF {
			b.Fatalf("expected END, got %v", err)
		}
	}
}
