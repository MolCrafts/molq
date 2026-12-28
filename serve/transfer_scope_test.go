package serve

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

func TestScopedTransferNamesNoOtherFiles(t *testing.T) {
	localAndRemote(t, func(f fileCall, root string) {
		t, in, out := f.t, root+"/in", root+"/out"
		makeDirs(t, in+"/src", in+"/dst", out)
		if err := os.WriteFile(in+"/src/a", []byte("a"), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, option := range []string{"--backup-dir=" + out, "--log-file=" + out + "/log", "--write-batch=" + out + "/b", "--link-dest=" + out, "-T" + out} {
			for _, scoped := range []string{"sources", "destination"} {
				source := map[string]any{"cluster": f.cluster, "path": in + "/src/"}
				destination := map[string]any{"cluster": f.cluster, "path": in + "/dst/"}
				map[string]map[string]any{"sources": source, "destination": destination}[scoped]["root"] = in
				_, err := f.service.Call("files.transfer", map[string]any{
					"sources": []any{source}, "destination": destination, "options": []any{"-a", "-b", option}})
				if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" {
					t.Fatalf("%s with a root for %s: %#v", option, scoped, err)
				}
			}
		}
		if left, _ := os.ReadDir(out); len(left) != 0 {
			t.Fatalf("outside: %v", left)
		}
	})
}

// "dir" copies the entry and "dir/" its content, also when the path is checked.
func TestScopedTransferKeepsTheMeaningOfTheTrailingSlash(t *testing.T) {
	localAndRemote(t, func(f fileCall, root string) {
		t := f.t
		makeDirs(t, root+"/src/sub")
		if err := os.WriteFile(root+"/src/sub/a", []byte("a"), 0o600); err != nil {
			t.Fatal(err)
		}
		link(t, "sub", root+"/src/link")
		for path, want := range map[string]string{"src/sub": "sub/a", "src/sub/": "a", "src/sub/.": "a", "src/link/": "a", "src": "src/sub/a"} {
			destination := t.TempDir()
			f.ok("files.transfer", map[string]any{
				"sources":     []any{map[string]any{"cluster": f.cluster, "path": root + "/" + path, "root": root}},
				"destination": map[string]any{"path": destination + "/"}, "options": []any{"-a"}})
			if _, err := os.Stat(filepath.Join(destination, want)); err != nil {
				t.Errorf("%s: %v", path, err)
			}
		}
		destination := t.TempDir()
		f.ok("files.transfer", map[string]any{
			"sources":     []any{map[string]any{"cluster": f.cluster, "path": root + "/src/link", "root": root}},
			"destination": map[string]any{"path": destination + "/"}, "options": []any{"-a"}})
		points(t, destination+"/link", "sub")
	})
}

func TestTransferWithALongFileListFinishes(t *testing.T) {
	if _, err := exec.LookPath("rsync"); err != nil {
		t.Skip("rsync is not installed")
	}
	root := t.TempDir()
	service := openTransferService(t, root)
	source, destination := filepath.Join(root, "src"), filepath.Join(root, "dst")
	makeDirs(t, source)
	const count = 5500
	for i := range count {
		if err := os.WriteFile(filepath.Join(source, fmt.Sprintf("%s-%05d", strings.Repeat("n", 200), i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	result := call(t, service, "files.transfer", map[string]any{
		"sources": []any{map[string]any{"path": source + "/"}}, "destination": map[string]any{"path": destination + "/"}, "options": []any{"-av"}})
	if copied, _ := os.ReadDir(destination); len(copied) != count {
		t.Fatalf("copied %d of %d", len(copied), count)
	}
	if output := result["output"].(string); len(output) > 1<<18 || !strings.Contains(output, "left out") {
		t.Fatalf("output has %d bytes", len(output))
	}
}

// A copy can take an hour. Its cluster still answers, and other copies queue.
func TestTransfersHaveTheirOwnPlaces(t *testing.T) {
	service := openTransferService(t, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	local := map[string]any{"kind": "local"}
	leave, err := service.acquireTransfer(ctx, location{clusterID: "a", transport: local}, location{transport: local})
	if err != nil {
		t.Fatal(err)
	}
	release, err := service.acquire(ctx, "a")
	if err != nil {
		t.Fatal("a copy blocks its cluster", err)
	}
	release()
	short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	if _, err := service.acquireTransfer(short, location{}, location{clusterID: "a"}); err == nil {
		t.Fatal("two copies of one cluster at a time")
	}
	leave()
	for i := range transferConcurrency {
		// Copies on this computer have no gate, only the common bound.
		if _, err := service.acquireTransfer(ctx, location{}, location{clusterID: []string{"", "", "a", "b"}[i]}); err != nil {
			t.Fatal(err)
		}
	}
	full, end := context.WithTimeout(ctx, 20*time.Millisecond)
	defer end()
	if _, err := service.acquireTransfer(full, location{}, location{}); err == nil {
		t.Fatal("no bound on copies")
	}
}

func TestQuotedRemoteShellReachesRsync(t *testing.T) {
	program := map[string]any{"command": []any{"/bin/it's", "a b"}}
	_, options, _, err := transferRoute([]location{{transport: program, path: "x"}}, location{transport: map[string]any{"kind": "local"}, path: "/y"})
	if err != nil || len(options) != 1 || !strings.Contains(options[0], transport.Quote("/bin/it's")+" "+transport.Quote("a b")) {
		t.Fatalf("options = %q, %v", options, err)
	}
}
