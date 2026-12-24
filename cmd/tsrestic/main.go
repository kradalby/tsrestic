// Command tsrestic serves restic repositories over Tailscale to clients that
// may add to them, but not delete from them. It also prunes them.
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

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stderr)

	stop()

	if err != nil {
		fmt.Fprintln(os.Stderr, "tsrestic:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stderr io.Writer) error {
	root := &ff.Command{
		Name:        "tsrestic",
		Usage:       "tsrestic <command>",
		ShortHelp:   "append-only restic repositories over Tailscale",
		Subcommands: []*ff.Command{newServeCmd(stderr), newPruneCmd(stderr)},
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
			// The local socket exists for a moment before it gets its mode.
			syscall.Umask(0o077)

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

func newPruneCmd(stderr io.Writer) *ff.Command {
	flags := ff.NewFlagSet("prune")
	o := prune.Options{Log: slog.New(slog.NewTextHandler(stderr, nil))}
	flags.StringVar(&o.Tailnet, 0, "tailnet", "", "tailnet that the store belongs to")
	flags.StringVar(&o.PasswordFile, 0, "password-file", "", "file with the password of the repository")
	flags.StringVar(&o.Socket, 0, "socket", "/run/tsrestic/local.sock", "local socket of the server")
	flags.StringVar(&o.UndoPath, 0, "undo-path", "", "directory whose ZFS dataset must have a recent snapshot; leave out for a cloud with a trash")
	flags.IntVar(&o.ReadParts, 0, "read-parts", 1, "read the data in this many weekly parts")

	return &ff.Command{
		Name:      "prune",
		Usage:     "tsrestic prune --tailnet NAME --password-file FILE [FLAGS] <store>/<repo> --keep-daily=N|--keep-within=DURATION ...",
		ShortHelp: "verify a repository, then forget and prune",
		Flags:     flags,
		Exec: func(ctx context.Context, args []string) error {
			if len(args) > 0 {
				o.Repo, o.Keep = args[0], args[1:]
			}

			return prune.Run(ctx, o)
		},
	}
}
