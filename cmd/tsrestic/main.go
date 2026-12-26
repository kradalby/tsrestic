// Command tsrestic serves restic repositories over Tailscale to clients that
// may add to them, but not delete from them. Clients use it to ask for a prune.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/peterbourgon/ff/v4"
	"github.com/peterbourgon/ff/v4/ffhelp"
	"github.com/prometheus/client_golang/prometheus"

	// Puts the metrics on /debug/varz too.
	_ "tailscale.com/tsweb/promvarz"

	"github.com/kradalby/tsrestic/config"
	"github.com/kradalby/tsrestic/prune"
	"github.com/kradalby/tsrestic/remote"
	"github.com/kradalby/tsrestic/serve"
)

var errPruneArgs = errors.New("prune needs --password-file and one URL")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stderr)

	stop()

	if err != nil {
		// Whoever reads it may hang.
		time.AfterFunc(time.Second, func() { os.Exit(1) })
		fmt.Fprintln(os.Stderr, "tsrestic:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stderr io.Writer) error {
	root := &ff.Command{
		Name:        "tsrestic",
		Usage:       "tsrestic <command>",
		ShortHelp:   "append-only restic repositories over Tailscale",
		Subcommands: []*ff.Command{newServeCmd(stderr), newPruneCmd()},
	}

	err := root.ParseAndRun(ctx, args)
	if errors.Is(err, ff.ErrHelp) || errors.Is(err, ff.ErrNoExec) {
		fmt.Fprint(stderr, ffhelp.Command(root.GetSelected()))

		return nil
	}

	return err
}

func newServeCmd(stderr io.Writer) *ff.Command {
	flags := ff.NewFlagSet("serve")
	path := flags.StringLong("config", "/etc/tsrestic/config.hujson", "configuration file")
	verbose := flags.BoolLong("verbose", "log the internals of tsnet")

	return &ff.Command{
		Name:      "serve",
		Usage:     "tsrestic serve [--config FILE]",
		ShortHelp: "join the tailnets and serve",
		Flags:     flags,
		Exec: func(ctx context.Context, _ []string) error {
			level := slog.LevelInfo
			if *verbose {
				level = slog.LevelDebug
			}

			log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))
			// rest-server logs its failures there.
			slog.SetDefault(log)

			conf, err := config.Load(*path)
			if err != nil {
				return err
			}

			if conf.RcloneConfig != "" {
				if err := remote.Setup(conf.RcloneConfig, conf.LoginTokenFiles, log); err != nil { //nolint:contextcheck // rclone is configured outside of any
					return err
				}
			}

			reg, _ := prometheus.DefaultRegisterer.(*prometheus.Registry)

			s, err := serve.New(conf, reg, log)
			if err != nil {
				return err
			}

			return s.Run(ctx)
		},
	}
}

func newPruneCmd() *ff.Command {
	flags := ff.NewFlagSet("prune")
	path := flags.StringLong("password-file", "", "file with the password of the repository")
	timeout := flags.DurationLong("timeout", 25*time.Hour, "time to wait for the end: the server gives up after 24h")

	return &ff.Command{
		Name:      "prune",
		Usage:     "tsrestic prune --password-file FILE https://<host>/<store>/<repo>",
		ShortHelp: "ask the server to verify a repository and delete its old snapshots",
		Flags:     flags,
		Exec: func(ctx context.Context, args []string) error {
			if len(args) != 1 || *path == "" {
				return errPruneArgs
			}

			file, err := os.Open(*path)
			if err != nil {
				return fmt.Errorf("reading the password: %w", err)
			}
			defer file.Close()

			// Of a wrong file no more than it takes to refuse it.
			password, err := io.ReadAll(io.LimitReader(file, prune.MaxPassword+1))
			if err != nil {
				return fmt.Errorf("reading the password: %w", err)
			}

			ctx, cancel := context.WithTimeout(ctx, *timeout)
			defer cancel()

			done := make(chan error, 1)

			go func() { done <- prune.Ask(ctx, args[0], password, os.Stdout) }()

			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				// Nothing else ends a write that nobody reads.
				return fmt.Errorf("%w: %w", prune.ErrCutOff, ctx.Err())
			}
		},
	}
}
