// Command agent collects host metrics, StatsD metrics and log lines on one
// machine and ships them to ingest.
//
// Every sample or log line the agent accepts is either delivered to ingest or
// counted in agent_dropped_items_total with a reason.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"watchtower/internal/agent"
)

func main() {
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go forceOnSecondSignal(sigs, cancel, os.Exit, os.Stderr)

	if err := run(ctx, os.Args[1:], os.Getenv, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "agent:", err)
		os.Exit(1)
	}
}

// forceOnSecondSignal starts a graceful stop on the first signal, and exits at
// once, without waiting for anything, on the second.
func forceOnSecondSignal(sigs <-chan os.Signal, stop func(), exit func(int), out io.Writer) {
	<-sigs
	stop()
	<-sigs
	fmt.Fprintln(out, "agent: second signal, exiting immediately; unsent data is lost")
	exit(1)
}

func run(ctx context.Context, args []string, getenv func(string) string, logOut io.Writer) error {
	cfg, err := agent.ParseFlags(args, getenv, logOut)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return fmt.Errorf("--log-level: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: level})).With("service", "agent")

	a, err := agent.New(cfg, agent.Options{Logger: log})
	if err != nil {
		return err
	}
	return a.Run(ctx)
}
