// Package storaged serves the pkg/tsdb storage engine over gRPC.
package storaged

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"time"

	"google.golang.org/grpc"

	"watchtower/internal/service"
	"watchtower/pkg/tsdb"
	storagev1 "watchtower/proto/storage/v1"
)

// Config is what storaged needs to run.
type Config struct {
	GRPCAddr string
	// DataDir is the root of everything storaged keeps. Metrics go in "metrics".
	DataDir string
	// Engine holds the engine's options. Its logger is replaced.
	Engine tsdb.Options
}

// Run serves until ctx is cancelled, or until the engine cannot go on. The port opens
// only once the data on disk has been read.
func Run(ctx context.Context, env service.Env, cfg Config) error {
	cfg.Engine.Logger = env.Log
	db, err := tsdb.Open(filepath.Join(cfg.DataDir, "metrics"), cfg.Engine)
	if err != nil {
		return err
	}
	defer db.Close()
	return serve(ctx, env, cfg.GRPCAddr, db)
}

func serve(ctx context.Context, env service.Env, addr string, db engine) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s := newServer(db, env.Log, env.Registry)
	srv := grpc.NewServer()
	storagev1.RegisterStorageServiceServer(srv, s)
	env.Log.Info("grpc listening", "addr", ln.Addr().String())

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		return err
	case err := <-s.failed:
		// Only a new process can find out what is on disk. Whoever runs this one is
		// expected to restart it, as compose does.
		srv.Stop()
		return fmt.Errorf("storage engine: %w", err)
	case <-ctx.Done():
	}

	// Let in-flight calls finish, but do not wait forever on a stuck client.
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
