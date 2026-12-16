package grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestStartAndGracefulStop(t *testing.T) {
	g := &Grpc{Address: "localhost:0", Raw: true, ctx: caddy.Context{Context: context.Background()}, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := g.Start(); err != nil {
		t.Fatal(err)
	}
	if g.srv == nil {
		t.Fatal("Start did not retain the server")
	}
	if err := g.Stop(); err != nil {
		t.Fatal(err)
	}

	started, release := make(chan struct{}), make(chan struct{})
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		close(started)
		<-release
		return stream.SendMsg(&emptypb.Empty{})
	}))
	go srv.Serve(lis)
	g.srv = srv
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	call := make(chan error, 1)
	go func() { call <- conn.Invoke(ctx, "/test.Service/Call", &emptypb.Empty{}, &emptypb.Empty{}) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopped := make(chan error, 1)
	go func() { stopped <- g.Stop() }()
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned before the call finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-call; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	t.Log("Stop waited for the in-flight call to complete")
}
