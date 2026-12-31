package serve

import (
	"context"
	"os"
	"path"
	"reflect"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

const transferTimeout = 90 * time.Second

// location is one rsync operand: a path on a registered cluster, or a path on
// the serve host when no cluster is named.
type location struct {
	clusterID string
	transport map[string]any
	path      string
	root      string
}

// far returns the Transport of a location on another machine, or nil.
func (l location) far() transport.Remote {
	remote, _ := transport.Create(l.transport).(transport.Remote)
	return remote
}

// operand spells the location the way rsync reads it from the side that runs.
func (l location) operand(remote bool) string {
	if remote {
		return l.far().Destination() + ":" + l.path
	}
	if l.path == "" {
		return "."
	}
	return l.path
}

// resolved returns the location with the path that rsync gets: "~" spelled out,
// and with a root the path that was checked against it. What the end of a path
// means to rsync stays: "dir" names the entry, "dir/" what is in it.
func (l location) resolved(ctx context.Context) (location, error) {
	contents := l.path == "" || l.path == "." || l.path == ".."
	for _, end := range []string{"/", "/.", "/.."} {
		contents = contents || strings.HasSuffix(l.path, end)
	}
	if l.root != "" && strings.Contains(l.path, "/./") {
		return l, protocol.Fail("INVALID_INPUT", "A transfer path with a root cannot contain /./", map[string]any{"path": l.path})
	}
	target := transport.Create(l.transport)
	at, err := scopedPath(ctx, target, l.path, l.root, !contents)
	if err != nil {
		return l, err
	}
	if l.root == "" {
		l.path = at
		return l, checkRoot(at)
	}
	if err := validateScopedTransfer(ctx, target, at, l.root); err != nil {
		return l, err
	}
	if contents {
		at = strings.TrimSuffix(at, "/") + "/"
	}
	l.path = at
	return l, checkRoot(at)
}

func (s *Service) transfer(ctx context.Context, params map[string]any) (any, error) {
	var sources []location
	for _, item := range anySlice(params["sources"]) {
		source, err := s.location(ctx, mapValue(item))
		if err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	if len(sources) == 0 {
		return nil, protocol.Fail("INVALID_INPUT", "Transfer requires at least one source", nil)
	}
	destination, err := s.location(ctx, mapValue(params["destination"]))
	if err != nil {
		return nil, err
	}
	check := protocol.CheckRsyncOption
	for _, item := range append(sources[:len(sources):len(sources)], destination) {
		if item.root != "" {
			check = protocol.CheckScopedRsyncOption
		}
	}
	args := []string{"rsync"}
	for _, option := range anySlice(params["options"]) {
		word, _ := option.(string)
		if err := check(word); err != nil {
			return nil, err
		}
		args = append(args, word)
	}
	for _, source := range sources[1:] {
		if !sameTransport(source.transport, sources[0].transport) {
			return nil, protocol.Fail("INVALID_INPUT", "All transfer sources must be on one host", nil)
		}
	}
	release, err := s.acquireTransfer(ctx, sources[0], destination)
	if err != nil {
		return nil, err
	}
	defer release()
	for i := range sources {
		if sources[i], err = sources[i].resolved(ctx); err != nil {
			return nil, err
		}
	}
	if destination, err = destination.resolved(ctx); err != nil {
		return nil, err
	}
	runner, rsh, operands, err := transferRoute(sources, destination)
	if err != nil {
		return nil, err
	}
	args = append(append(append(args, rsh...), "--"), operands...)
	deadline := transferTimeout
	if seconds, ok := protocol.Int(params["timeout_seconds"]); ok {
		deadline = time.Duration(seconds) * time.Second
	}
	// rsync -v names every file. A long list must not stop the copy.
	result, err := runner.Run(transport.Abridge(ctx), args, deadline, nil, false)
	if err != nil {
		if failure, ok := err.(*protocol.Error); ok && failure.Context["dispatched"] == true {
			return nil, protocol.FailOutcome("OUTCOME_UNKNOWN", "Target transfer outcome is uncertain", "unknown", failure.Context)
		}
		return nil, err
	}
	if result.ReturnCode != 0 {
		return nil, protocol.FailOutcome("FILE_UNAVAILABLE", "Target rsync transfer failed", "unknown", map[string]any{
			"returncode": result.ReturnCode, "stderr": strings.ToValidUTF8(string(result.Stderr), "�"),
		})
	}
	return map[string]any{"outcome": "applied", "output": result.Text()}, nil
}

// transferRoute chooses the side that runs rsync. One shared host runs it
// there with plain paths; otherwise the serve host runs it and names the other
// side by its destination, as rsync itself allows exactly one remote side. The returned
// rsh options must precede the operand separator.
func transferRoute(sources []location, destination location) (transport.Transport, []string, []string, error) {
	operands := make([]string, 0, len(sources)+1)
	if sameTransport(sources[0].transport, destination.transport) {
		for _, source := range sources {
			operands = append(operands, source.operand(false))
		}
		if len(sources) == 1 && path.Clean(sources[0].operand(false)) == path.Clean(destination.operand(false)) {
			return nil, nil, nil, protocol.Fail("INVALID_INPUT", "Transfer source and destination are the same path", nil)
		}
		return transport.Create(sources[0].transport), nil, append(operands, destination.operand(false)), nil
	}
	remote := sources[0].far()
	fetch := remote != nil
	if !fetch {
		remote = destination.far()
	} else if destination.far() != nil {
		return nil, nil, nil, protocol.Fail("TRANSFER_UNSUPPORTED", "Two distinct remote targets require explicit staging; no remote alias guessing", nil)
	}
	// Older rsync clients pass remote operands through the login shell.
	// A scoped operand must not expand into paths the scope check never saw.
	for _, item := range append(append([]location{}, sources...), destination) {
		if item.far() != nil && item.root != "" && strings.ContainsAny(item.path, " \t\r\n*?[]\\'\"$`;&|<>(){}!#~") {
			return nil, nil, nil, protocol.Fail("INVALID_INPUT", "Scoped remote transfer requires a literal shell-safe path", nil)
		}
	}
	for _, source := range sources {
		operands = append(operands, source.operand(fetch))
	}
	operands = append(operands, destination.operand(!fetch))
	shell, err := remote.Command()
	if err != nil {
		return nil, nil, nil, err
	}
	quoted := make([]string, len(shell))
	for i, word := range shell {
		quoted[i] = transport.Quote(word)
	}
	return transport.Local{}, []string{"--rsh=" + strings.Join(quoted, " ")}, operands, nil
}

// location resolves one wire FileLocation. A path on a cluster follows rsync's
// host:path rule and is relative to that login's home; a serve-host path is
// absolute because the serve process has no meaningful working directory.
func (s *Service) location(ctx context.Context, value map[string]any) (location, error) {
	requested, _ := value["path"].(string)
	if strings.ContainsAny(requested, "\n\r") {
		return location{}, protocol.Fail("INVALID_INPUT", "Transfer paths are single-line", nil)
	}
	name := stringField(value["cluster"])
	if name == "" {
		if !strings.HasPrefix(requested, "/") {
			return location{}, protocol.Fail("INVALID_INPUT", "Serve-host transfer paths must be absolute", map[string]any{"path": requested})
		}

		return location{transport: map[string]any{"kind": "local"}, path: requested, root: stringField(value["root"])}, checkRoot(requested)
	}
	cluster, _, err := s.fileBinding(name)
	if err != nil {
		return location{}, err
	}
	binding, err := s.binding(ctx, cluster)
	if err != nil {
		return location{}, err
	}
	if _, none := transport.Create(binding).(transport.None); none {
		return location{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "Unknown transport of this Cluster", map[string]any{
			"cluster": name, "transport": binding["kind"], "dispatched": false,
		})
	}
	resolved, err := clusterPath(binding, requested)
	if err != nil {
		return location{}, err
	}

	return location{clusterID: stringField(cluster["id"]), transport: binding, path: resolved, root: stringField(value["root"])}, checkRoot(resolved)
}

// clusterPath makes a local-transport path absolute against the serve user's
// home, the directory an SSH login would start in.
func clusterPath(binding map[string]any, requested string) (string, error) {
	if binding["kind"] != "local" || strings.HasPrefix(requested, "/") {
		return requested, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", protocol.Fail("FILE_UNAVAILABLE", "Cannot resolve the home directory for a relative path", nil)
	}
	if requested == "~" {
		requested = ""
	} else {
		requested = strings.TrimPrefix(requested, "~/")
	}
	// Preserve components for the target-side root constraint, including `..`.
	resolved := strings.TrimSuffix(home, "/") + "/" + requested
	return resolved, nil
}

func checkRoot(requested string) error {
	if strings.HasPrefix(requested, "/") && path.Clean(requested) == "/" {
		return protocol.Fail("INVALID_INPUT", "Transfer of the filesystem root is rejected", nil)
	}
	return nil
}

// acquireTransfer takes one of the few places for long copies: one at a time for
// each cluster. The queries and mutations of that cluster go on meanwhile.
func (s *Service) acquireTransfer(ctx context.Context, source, destination location) (func(), error) {
	id := source.clusterID
	if id == "" {
		id = destination.clusterID
	}
	key := ""
	if id != "" {
		key = "transfer " + id
	}
	return s.enter(ctx, id, key, s.copySlots)
}

// clusterTransport is the Transport a Cluster is registered with. A lifecycle
// stands for one: its machine has an address only while it is open (binding).
func clusterTransport(cluster map[string]any) map[string]any {
	if hasLifecycle(cluster) {
		return map[string]any{"kind": "lifecycle"}
	}
	if binding := mapValue(cluster["transport"]); len(binding) > 0 {
		return binding
	}
	return map[string]any{"kind": "local"}
}

func sameTransport(left, right map[string]any) bool {
	return reflect.DeepEqual(left, right)
}
