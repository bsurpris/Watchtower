// Command storaged serves the pkg/tsdb storage engine over the network.
package main

import (
	"context"
	"net"
	"time"

	"google.golang.org/grpc"

	"watchtower/internal/service"
	storagev1 "watchtower/proto/storage/v1"
)

func main() {
	service.Main("storaged", ":8084", run)
}

func run(ctx context.Context, env service.Env) error {
	// Loopback by default so a local run does not expose an open write endpoint.
	// The compose file sets GRPC_ADDR so other containers can reach it.
	ln, err := net.Listen("tcp", service.Getenv("GRPC_ADDR", "127.0.0.1:9084"))
	if err != nil {
		return err
	}

	srv := grpc.NewServer()
	storagev1.RegisterStorageServiceServer(srv, newServer(env.Registry))
	env.Log.Info("grpc listening", "addr", ln.Addr().String())

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	// Let in-flight writes finish, but do not wait forever on a stuck client.
	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		srv.Stop()
	}
	return nil
}
