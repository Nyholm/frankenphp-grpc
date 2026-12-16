package grpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/dunglas/frankenphp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestStartAndGracefulStop(t *testing.T) {
	original := grpcServerFactory
	t.Cleanup(func() { grpcServerFactory = original })
	called := false
	grpcServerFactory = func() *grpc.Server { called = true; return grpc.NewServer() }
	var logs bytes.Buffer
	g := &Grpc{Address: "localhost:0", Raw: true, ctx: caddy.Context{Context: context.Background()}, logger: slog.New(slog.NewTextHandler(&logs, nil))}
	if err := g.Start(); err != nil {
		t.Fatal(err)
	}
	if called || !strings.Contains(logs.String(), "WARN") || !strings.Contains(logs.String(), "raw mode ignores") {
		t.Fatalf("factory called = %v, logs = %q", called, logs.String())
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
	if g.srv != nil {
		t.Fatal("Stop did not clear the server")
	}
	t.Log("Stop waited for the in-flight call to complete")
}

func TestInvalidMinThreads(t *testing.T) {
	for _, value := range []string{"nope", "0", "-1", "1"} {
		t.Run(value, func(t *testing.T) {
			g := &Grpc{}
			err := g.UnmarshalCaddyfile(caddyfile.NewTestDispenser("grpc {\n min_threads " + value + "\n}"))
			if value == "1" {
				if err != nil || g.NumThreads != 1 {
					t.Fatalf("expected 1 thread, got %d, %v", g.NumThreads, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), value) {
				t.Fatalf("expected error naming the invalid value, got %v", err)
			}
		})
	}
}

func TestMaxCallDurationConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
		valid bool
	}{{"0", 0, true}, {"3s", 3 * time.Second, true}, {"-1s", 0, false}, {"bad", 0, false}} {
		t.Run(tc.value, func(t *testing.T) {
			g := &Grpc{}
			err := g.UnmarshalCaddyfile(caddyfile.NewTestDispenser("grpc {\n max_call_duration " + tc.value + "\n}"))
			if tc.valid && (err != nil || time.Duration(g.MaxCallDuration) != tc.want) {
				t.Fatalf("duration = %v, err = %v", g.MaxCallDuration, err)
			}
			if !tc.valid && (err == nil || !strings.Contains(err.Error(), tc.value)) {
				t.Fatalf("expected error naming invalid value, got %v", err)
			}
		})
	}
}

type blockingWorkers struct {
	started  chan struct{}
	release  chan struct{}
	finished chan struct{}
}

func (f blockingWorkers) SendRequest(http.ResponseWriter, *http.Request) error { return nil }
func (f blockingWorkers) SendMessage(context.Context, any, http.ResponseWriter) (any, error) {
	close(f.started)
	<-f.release
	close(f.finished)
	return "ok", nil
}
func (f blockingWorkers) NumThreads() int { return 1 }

func TestHandleRequestBound(t *testing.T) {
	original, duration := w, maxCallDuration
	t.Cleanup(func() { w, maxCallDuration = original, duration })
	for _, tc := range []struct {
		name     string
		duration time.Duration
		cancel   bool
		code     codes.Code
	}{
		{"deadline", 30 * time.Millisecond, false, codes.DeadlineExceeded},
		{"cancel", 0, true, codes.Canceled},
		{"unbounded", 0, false, codes.OK},
		{"quick", time.Second, false, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker := blockingWorkers{make(chan struct{}), make(chan struct{}), make(chan struct{})}
			w, maxCallDuration = worker, tc.duration
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan error, 1)
			start := time.Now()
			go func() {
				value, err := HandleRequest(ctx, nil)
				if err == nil && value != "ok" {
					err = fmt.Errorf("unexpected response %v", value)
				}
				result <- err
			}()
			<-worker.started
			if tc.cancel {
				cancel()
			}
			if tc.name == "unbounded" {
				select {
				case err := <-result:
					t.Fatalf("unbounded call returned early: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
			}
			if tc.code == codes.OK {
				close(worker.release)
			}
			select {
			case err := <-result:
				if status.Code(err) != tc.code {
					t.Fatalf("got %v, want %v", err, tc.code)
				}
				if tc.name == "deadline" && time.Since(start) < tc.duration {
					t.Fatal("deadline returned early")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("call did not return")
			}
			if tc.code != codes.OK {
				close(worker.release)
			}
			select {
			case <-worker.finished:
			case <-time.After(time.Second):
				t.Fatal("worker did not finish")
			}
		})
	}
}

func TestRawCodecInvalidType(t *testing.T) {
	codec := rawCodec{}
	for _, value := range []any{"bad", (*[]byte)(nil)} {
		if _, err := codec.Marshal(value); err == nil {
			t.Fatalf("Marshal(%T) succeeded", value)
		}
		if err := codec.Unmarshal(nil, value); err == nil {
			t.Fatalf("Unmarshal(%T) succeeded", value)
		}
	}
}

type failingWorkers struct{ err error }

func (f failingWorkers) SendRequest(http.ResponseWriter, *http.Request) error { return f.err }
func (f failingWorkers) SendMessage(context.Context, any, http.ResponseWriter) (any, error) {
	return nil, f.err
}
func (f failingWorkers) NumThreads() int { return 0 }

type requestStream struct {
	grpc.ServerStream
	received int
	extra    bool
}

func (s *requestStream) Context() context.Context { return context.Background() }
func (s *requestStream) RecvMsg(any) error {
	if s.received > 0 && !s.extra || s.received > 1 {
		return io.EOF
	}
	s.received++
	return nil
}

func TestRawRejectsStreaming(t *testing.T) {
	g := &Grpc{}
	if err := g.handleRaw(nil, &requestStream{extra: true}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("got %v, want Unimplemented", err)
	}
}

func TestRawWorkerDeadline(t *testing.T) {
	original, duration := w, maxCallDuration
	t.Cleanup(func() { w, maxCallDuration = original, duration })
	worker := blockingWorkers{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	w, maxCallDuration = worker, 30*time.Millisecond
	g := &Grpc{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	err := g.handleRaw(nil, &requestStream{})
	close(worker.release)
	<-worker.finished
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
}

func TestRawWorkerError(t *testing.T) {
	original := w
	t.Cleanup(func() { w = original })
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"shutdown", fmt.Errorf("wrapped: %w", frankenphp.ErrNotRunning), codes.Unavailable},
		{"max wait", fmt.Errorf("wrapped: %w", frankenphp.ErrMaxWaitTimeExceeded), codes.Unavailable},
		{"other", errors.New("worker broke"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w = failingWorkers{tc.err}
			var logs bytes.Buffer
			g := &Grpc{logger: slog.New(slog.NewTextHandler(&logs, nil))}
			err := g.handleRaw(nil, &requestStream{})
			if status.Code(err) != tc.code || !strings.Contains(logs.String(), tc.err.Error()) {
				t.Fatalf("code = %v, logs = %q", status.Code(err), logs.String())
			}
		})
	}
}
