// Package lifecycle opens and closes the machine behind a Cluster. It moves no
// files and submits no jobs: the Transport and the Scheduler do that.
package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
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
	// Connection is the SSH destination of an open machine.
	Connection map[string]any `json:"connection"`
	// Reason says why a machine ended, when it did not end on request.
	Reason string `json:"reason"`
}

// Lifecycle opens, observes and closes the one machine of a Cluster. id is the
// Cluster ID. Every call may be repeated: Open on a machine that exists and
// Close on one that is gone do nothing. An error never means closed.
type Lifecycle interface {
	Open(ctx context.Context, id string, capacity map[string]any) error
	Status(ctx context.Context, id string) (Status, error)
	Close(ctx context.Context, id string) error
}

// Command runs a program of the site once per call: "<command> open|status|close",
// with the request as JSON on stdin and {"result": ...} or {"error": ...} on stdout.
type Command struct {
	argv   []string
	config any
}

// Create reads the lifecycle of a Cluster definition.
func Create(definition map[string]any) Command {
	command := Command{config: definition["config"]}
	if command.config == nil {
		command.config = map[string]any{}
	}
	items, _ := definition["command"].([]any)
	for _, item := range items {
		word, _ := item.(string)
		command.argv = append(command.argv, word)
	}
	return command
}

func (c Command) Open(ctx context.Context, id string, capacity map[string]any) error {
	_, err := c.call(ctx, "open", map[string]any{"id": id, "capacity": capacity})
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
	var document any
	decoder := json.NewDecoder(bytes.NewReader(result.Stdout))
	if err = decoder.Decode(&document); err == nil {
		err = protocol.Current().ValidateDocument(document, "#/$defs/LifecycleReply")
	}
	if err != nil {
		// The end of stderr names a broken installation; it also is all there is.
		stderr := strings.TrimSpace(strings.ToValidUTF8(string(result.Stderr), "\uFFFD"))
		return Status{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "The lifecycle command gave no valid answer", map[string]any{
			"command": c.argv[0], "call": verb, "returncode": result.ReturnCode, "stderr": stderr[max(0, len(stderr)-1024):],
		})
	}
	var reply struct {
		Result Status
		Error  *protocol.Error
	}
	if err := json.Unmarshal(result.Stdout, &reply); err != nil {
		return Status{}, err
	}
	if reply.Error != nil {
		return Status{}, protocol.Fail(reply.Error.Kind, reply.Error.Message, reply.Error.Context)
	}
	if verb == "status" && reply.Result.State == "" {
		return Status{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "The lifecycle command reported no state", map[string]any{"command": c.argv[0]})
	}
	return reply.Result, nil
}
