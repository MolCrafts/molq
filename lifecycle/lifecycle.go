// Package lifecycle opens and closes the machine behind a Cluster. It moves no
// files and submits no jobs: the Transport and the Scheduler do that.
package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

// Limit bounds one call. Opening a machine takes longer: Open asks for it, and
// Status tells when it is there.
const Limit = 90 * time.Second

// The states a machine can report.
const (
	Opening = "opening"
	Open    = "open"
	Closed  = "closed"
)

// Status is one observation of a machine.
type Status struct {
	State string `json:"state"`
	// Connection is what the Transport needs to reach an open machine.
	Connection map[string]any `json:"connection"`
	// Reason says why a machine ended, when it did not end on request.
	Reason string `json:"reason"`
}

// Command opens, observes and closes the machine named id. Every call may be
// repeated: Open on a machine that exists and Close on one that is gone do
// nothing. An error never means closed. It runs a program of the site once per call: "<command> open|status|close",
// with the request as JSON on stdin and {"result": ...} or {"error": ...} on stdout.
type Command struct {
	argv   []string
	config any
}

// Create reads the lifecycle of a Cluster definition.
func Create(definition map[string]any) Command {
	argv, config := protocol.Program(definition)
	return Command{argv: argv, config: config}
}

// Open asks for a machine of the given size. An empty image means the one of the
// configuration.
func (c Command) Open(ctx context.Context, id string, capacity map[string]any, image string) error {
	request := map[string]any{"id": id, "capacity": capacity}
	if image != "" {
		request["image"] = image
	}
	_, err := c.call(ctx, "open", request)
	return err
}

func (c Command) Status(ctx context.Context, id string) (Status, error) {
	return c.call(ctx, "status", map[string]any{"id": id})
}

func (c Command) Close(ctx context.Context, id string) error {
	_, err := c.call(ctx, "close", map[string]any{"id": id})
	return err
}

func (c Command) call(ctx context.Context, verb string, request map[string]any) (Status, error) {
	request["config"] = c.config
	body, err := json.Marshal(request)
	if err != nil {
		return Status{}, err
	}
	argv := append(append([]string{}, c.argv...), verb)
	result, err := (transport.Local{}).Run(ctx, argv, Limit, body, true)
	if err != nil {
		return Status{}, err
	}
	var status Status
	failure, err := protocol.ReadReply(result.Stdout, "LifecycleReply", &status)
	switch {
	case err != nil:
		// The end of stderr names a broken installation; it also is all there is.
		stderr := strings.TrimSpace(protocol.Text(result.Stderr))
		return Status{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "The lifecycle command gave no valid answer", map[string]any{
			"command": c.argv[0], "call": verb, "returncode": result.ReturnCode, "stderr": stderr[max(0, len(stderr)-1024):],
		})
	case failure != nil:
		return Status{}, failure
	case verb == "status" && status.State == "":
		return Status{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "The lifecycle command reported no state", map[string]any{"command": c.argv[0]})
	}
	if note := strings.TrimSpace(protocol.Text(result.Stderr)); note != "" && verb == "open" {
		// What the program has to say although it did what it was asked.
		fmt.Fprintf(os.Stderr, "molq serve: %s open: %s\n", c.argv[0], note[max(0, len(note)-1024):])
	}
	return status, nil
}
