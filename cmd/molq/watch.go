package main

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/MolCrafts/molq/client"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/watch"
)

func runWatch(args []string) error {
	flags, positionals, err := parseOptions("watch", args)
	if err != nil {
		return err
	}
	if len(positionals) > 0 {
		return protocol.Fail("INVALID_INPUT", "Name the clusters to watch with --cluster", map[string]any{"word": positionals[0]})
	}
	options, file, err := connect(flags)
	if err != nil {
		return err
	}
	settings := file.Client.Watch
	if settings.Interval < 0 || settings.Interval > maxSeconds {
		return protocol.Fail("INVALID_INPUT", "client.watch.interval must be a positive number of seconds", nil)
	}
	names := settings.Clusters
	if len(flags["--cluster"]) > 0 {
		names = flags["--cluster"]
	}
	session := &session{options: options, wire: client.New(options)}
	defer func() { _ = session.wire.Close() }()
	err = watch.Run(context.Background(), session, watch.Options{
		Interval:    time.Duration(secondsOption(flags, "--interval", settings.Interval) * float64(time.Second)),
		Clusters:    names,
		ProjectRoot: first(flags["--project-root"]), NerveEndpoint: settings.NerveEndpoint,
		Once: len(flags["--once"]) > 0, Out: os.Stdout,
	})
	var reported *watch.ReportedError
	if errors.As(err, &reported) {
		var failure *protocol.Error
		if errors.As(reported.Err, &failure) {
			return commandExit{protocol.Current().ExitCode(failure.Kind)}
		}
		return commandExit{1}
	}
	return err
}

// session starts another temporary serve process when one has ended: watch only
// reads, so asking again can repeat nothing.
type session struct {
	options client.Options
	wire    *caller
}

func (s *session) CallContext(ctx context.Context, method string, params map[string]any) (any, error) {
	if s.wire.Closed() {
		_ = s.wire.Close()
		s.wire = client.New(s.options)
	}
	return s.wire.CallContext(ctx, method, params)
}
