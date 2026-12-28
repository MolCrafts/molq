package transport

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// Remote is a Transport to another machine. It starts commands there the way
// ssh does, which is also all that rsync needs to move files.
type Remote interface {
	Transport
	// Command comes before the destination on the command line.
	Command() ([]string, error)
	Destination() string
}

// Program is a Remote that a site brings along. molq runs it like ssh:
//
//	<command> <settings> target <words...>
//
// It joins the words with spaces and has a shell of the target run them, with
// its own stdin, stdout, stderr and exit code. 255 means that it could not
// connect. The settings are one JSON object: the config of the definition, and
// the connection that a lifecycle reported.
type Program struct {
	argv       []string
	config     any
	connection any
}

func (p Program) Destination() string { return "target" }

func (p Program) Command() ([]string, error) {
	settings := map[string]any{"config": p.config}
	if p.connection != nil {
		settings["connection"] = p.connection
	}
	body, err := json.Marshal(settings)
	return append(append([]string{}, p.argv...), string(body)), err
}

func (p Program) Run(ctx context.Context, argv []string, timeout time.Duration, input []byte, hasInput bool) (Result, error) {
	args, err := p.Command()
	if err != nil {
		return Result{}, err
	}
	result, err := (Local{}).Run(ctx, append(args, p.Destination(), shellJoin(argv)), timeout, input, hasInput)
	if err == nil && result.ReturnCode == 255 {
		stderr := strings.TrimSpace(strings.ToValidUTF8(string(result.Stderr), "\uFFFD"))
		return Result{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "The transport program could not connect", map[string]any{
			"command": p.argv[0], "diagnostic": stderr[max(0, len(stderr)-2048):], "dispatched": true,
		})
	}
	return result, err
}

func (p Program) Read(ctx context.Context, path string, offset, limit int) ([]byte, error) {
	return readRemote(ctx, p, path, offset, limit)
}

func (p Program) Write(ctx context.Context, path string, data []byte, offset *int) error {
	return writeRemote(ctx, p, path, data, offset)
}
