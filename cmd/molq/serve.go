package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/MolCrafts/molq/config"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/rpc"
	"github.com/MolCrafts/molq/serve"
	"github.com/MolCrafts/molq/transport"
)

const (
	defaultHost = "127.0.0.1"
	defaultPort = 17891
	// headerLimit bounds how long a connection may take to say what it wants.
	headerLimit = 10 * time.Second
	// stopLimit is how long running calls may go on after a signal to stop.
	stopLimit = 30 * time.Second
)

func runServe(args []string) error {
	if len(args) == 1 && args[0] == "--file-io" {
		return transport.FileIO(os.Stdin, os.Stdout)
	}
	flags, positionals, err := parseOptions("serve", args)
	if err != nil {
		return err
	}
	if len(positionals) > 0 {
		return protocol.Fail("INVALID_INPUT", "usage: molq serve [--stdio] [--host ADDR] [--port N]", map[string]any{"word": positionals[0]})
	}
	file, path, err := config.Open(first(flags["--config"]))
	if err != nil {
		return err
	}
	if file.Serve.Port < 0 || file.Serve.Port > 65535 {
		return protocol.Fail("INVALID_INPUT", "serve.port must be a port from 1 to 65535", map[string]any{"path": path})
	}
	database := orString(orString(first(flags["--registry"]), file.Client.Registry), registry.DefaultPath())
	if len(flags["--stdio"]) > 0 {
		service, err := serve.Open(database)
		if err != nil {
			return err
		}
		defer service.Close()
		return rpc.Stdio(service, os.Stdin, os.Stdout)
	}
	host := orString(orString(first(flags["--host"]), file.Serve.Host), defaultHost)
	port := integerOption(flags, "--port", file.Serve.Port)
	if port == 0 {
		port = defaultPort
	}
	// Before the registry is opened: a second serve must not start its queue there.
	listener, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	service, err := serve.Open(database)
	if err != nil {
		return err
	}
	defer service.Close()
	handler, err := rpc.Handler(service, file.Serve.Token)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return listen(ctx, stop, listener, handler)
}

// listen serves until ctx ends, and then lets the running calls finish. release
// gives the signals back, so that a second one ends the process at once.
func listen(ctx context.Context, release func(), listener net.Listener, handler http.Handler) error {
	// No write timeout: a transfer may take an hour before it answers.
	server := &http.Server{Handler: handler, ReadHeaderTimeout: headerLimit}
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	release()
	limit, cancel := context.WithTimeout(context.Background(), stopLimit)
	defer cancel()
	if err := server.Shutdown(limit); errors.Is(err, context.DeadlineExceeded) {
		return server.Close()
	} else if err != nil {
		return err
	}
	return nil
}
