package serve

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

// fileCall sends files.* requests to one cluster.
type fileCall struct {
	t       *testing.T
	service *Service
	cluster string
}

func (f fileCall) ok(method string, params map[string]any) map[string]any {
	f.t.Helper()
	if method != "files.transfer" { // Its locations name their own cluster.
		params["cluster"] = f.cluster
	}
	result, err := f.service.Call(method, params)
	if err != nil {
		failure, _ := err.(*protocol.Error)
		f.t.Fatalf("%s %v: %#v", method, params, failure)
	}
	return result.(map[string]any)
}

func (f fileCall) refused(method string, params map[string]any, reason string) {
	f.t.Helper()
	params["cluster"] = f.cluster
	_, err := f.service.Call(method, params)
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "FILE_UNAVAILABLE" || failure.Context["reason"] != reason || failure.Outcome != "not_applied" {
		f.t.Fatalf("%s %v: %#v, want %s", method, params, err, reason)
	}
}

// localAndRemote runs a test on a local cluster and on one behind ssh.
func localAndRemote(t *testing.T, check func(f fileCall, root string)) {
	loopbackSSH(t)
	for _, name := range []string{"from", "remote"} {
		t.Run(name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			service := openTransferService(t, root)
			register(t, service, map[string]any{"name": "remote", "scheduler": "shell", "transport": map[string]any{"kind": "ssh", "alias": "fixture"}})
			check(fileCall{t, service, name}, root)
		})
	}
}

func makeDirs(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := os.MkdirAll(name, 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

func link(t *testing.T, target, name string) {
	t.Helper()
	if err := os.Symlink(target, name); err != nil {
		t.Fatal(err)
	}
}

func points(t *testing.T, name, want string) {
	t.Helper()
	if got, err := os.Readlink(name); err != nil || got != want {
		t.Errorf("%s -> %q (%v), want %q", name, got, err, want)
	}
}

func encoded(value string) string { return base64.StdEncoding.EncodeToString([]byte(value)) }

func TestRenameReplacesALinkAndNeverEntersADirectory(t *testing.T) {
	localAndRemote(t, func(f fileCall, root string) {
		t, at := f.t, func(name string) string { return filepath.Join(root, name) }
		makeDirs(t, at("run1"), at("run2"))
		for _, bounds := range []string{"", root} {
			os.Remove(at("current"))
			link(t, "run1", at("current"))
			link(t, "run2", at("next"))
			f.ok("files.rename", map[string]any{"path": at("next"), "target": at("current"), "root": rootOr(bounds)})
			points(t, at("current"), "run2")
			for _, dir := range []string{"run1", "run2"} {
				if inside, _ := os.ReadDir(at(dir)); len(inside) != 0 {
					t.Fatalf("%s holds %v", dir, inside)
				}
			}
			if _, err := os.Lstat(at("next")); !os.IsNotExist(err) {
				t.Fatal("the renamed link is still there")
			}
		}
		if err := os.WriteFile(at("file"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		f.refused("files.rename", map[string]any{"path": at("file"), "target": at("run1")}, "is_directory")
		f.refused("files.rename", map[string]any{"path": at("run1"), "target": at("run2")}, "is_directory")
		f.refused("files.rename", map[string]any{"path": at("run1"), "target": at("file")}, "not_directory")
		f.refused("files.rename", map[string]any{"path": at("run1"), "target": at("current")}, "not_directory")
		f.ok("files.rename", map[string]any{"path": at("file"), "target": at("current")})
		if data, err := os.ReadFile(at("current")); err != nil || string(data) != "x" {
			t.Fatalf("file over a link: %q %v", data, err)
		}
	})
}

// rootOr leaves out an empty root, which the schema refuses, by naming "/".
func rootOr(root string) string {
	if root == "" {
		return "/"
	}
	return root
}

// Where mv knows neither -T nor -h the link is taken away first, and put back
// when the move fails.
func TestRenameWithoutAtomicMove(t *testing.T) {
	localAndRemote(t, func(f fileCall, root string) {
		t := f.t
		bin := t.TempDir()
		mv := "#!/bin/sh\ncase \"$2\" in -T|-h) exit 64;; esac\n[ -e \"$MV_FAILS\" ] && exit 1\nexec /bin/mv \"$@\"\n"
		if err := os.WriteFile(filepath.Join(bin, "mv"), []byte(mv), 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
		makeDirs(t, root+"/run1", root+"/run2")
		link(t, "run1", root+"/current")
		link(t, "run2", root+"/next")
		t.Setenv("MV_FAILS", root+"/run1")
		params := map[string]any{"cluster": f.cluster, "path": root + "/next", "target": root + "/current"}
		if _, err := f.service.Call("files.rename", params); err == nil {
			t.Fatal("a failed move was reported as success")
		}
		points(t, root+"/current", "run1")
		points(t, root+"/next", "run2")
		t.Setenv("MV_FAILS", "")
		f.ok("files.rename", params)
		points(t, root+"/current", "run2")
	})
}

func TestSymlinkAndItsSiblingsSayWhy(t *testing.T) {
	localAndRemote(t, func(f fileCall, root string) {
		t, at := f.t, func(name string) string { return filepath.Join(root, name) }
		makeDirs(t, at("dir"))
		link(t, "nowhere", at("dangling"))
		for _, name := range []string{"dir", "dangling", "registry.db"} {
			f.refused("files.symlink", map[string]any{"path": at(name), "target": "x"}, "exists")
		}
		if inside, _ := os.ReadDir(at("dir")); len(inside) != 0 {
			t.Fatalf("dir holds %v", inside)
		}
		f.refused("files.symlink", map[string]any{"path": at("no/such"), "target": "x"}, "not_found")
		f.refused("files.chmod", map[string]any{"path": at("none"), "mode": 0o644}, "not_found")
		f.refused("files.read", map[string]any{"path": at("none")}, "not_found")
		f.refused("files.read", map[string]any{"path": at("dir")}, "is_directory")
		f.refused("files.write", map[string]any{"path": at("dir"), "data": encoded("x")}, "is_directory")
		f.refused("files.write", map[string]any{"path": at("dir"), "data": encoded("x"), "root": root}, "is_directory")
		f.ok("files.symlink", map[string]any{"path": at("made"), "target": "dir"})
		points(t, at("made"), "dir")
	})
}

func TestTildeIsTheHomeOfTheTarget(t *testing.T) {
	localAndRemote(t, func(f fileCall, root string) {
		t := f.t
		t.Setenv("HOME", root)
		work := t.TempDir()
		t.Chdir(work)
		if f.cluster == "remote" {
			root = strings.TrimSuffix(root, "/")
		}
		f.ok("files.mkdir", map[string]any{"path": "~/dir"})
		f.ok("files.write", map[string]any{"path": "~/dir/file", "data": encoded("text")})
		if got := f.ok("files.read", map[string]any{"path": "~/dir/file"})["data"]; got != encoded("text") {
			t.Fatalf("read = %v", got)
		}
		f.ok("files.touch", map[string]any{"path": "~/dir/other"})
		f.ok("files.chmod", map[string]any{"path": "~/dir/other", "mode": 0o600})
		f.ok("files.rename", map[string]any{"path": "~/dir/other", "target": "~/dir/moved"})
		f.ok("files.symlink", map[string]any{"path": "~/link", "target": "~/dir"})
		points(t, root+"/link", root+"/dir")
		if stat := f.ok("files.stat", map[string]any{"path": "~/link"}); stat["is_symlink"] != true || stat["kind"] != "directory" {
			t.Fatalf("stat = %v", stat)
		}
		if entries := f.ok("files.list", map[string]any{"path": "~/dir"})["entries"].([]map[string]any); len(entries) != 2 {
			t.Fatalf("entries = %v", entries)
		}
		if got := f.ok("files.resolve", map[string]any{"path": "~/link/file"})["path"]; got != root+"/dir/file" {
			t.Fatalf("resolved = %v", got)
		}
		f.ok("files.transfer", map[string]any{
			"sources":     []any{map[string]any{"cluster": f.cluster, "path": "~/dir/"}},
			"destination": map[string]any{"cluster": f.cluster, "path": "~/copy/"}, "options": []any{"-a"}})
		if data, err := os.ReadFile(root + "/copy/file"); err != nil || string(data) != "text" {
			t.Fatalf("copy = %q, %v", data, err)
		}
		f.ok("files.remove", map[string]any{"path": "~/link"})
		f.ok("files.remove", map[string]any{"path": "~/dir", "directory": true, "recursive": true})
		if left, _ := os.ReadDir(work); len(left) != 0 {
			t.Fatalf("a literal ~ in the working directory: %v", left)
		}
	})
}

// With a root the checked path is the one that is acted on, but a request about
// a link is about the link.
func TestScopedRequestsActOnTheCheckedPath(t *testing.T) {
	localAndRemote(t, func(f fileCall, root string) {
		t, at := f.t, func(name string) string { return filepath.Join(root, name) }
		makeDirs(t, at("in/dir"), at("out"))
		link(t, "dir/file", at("in/link"))
		link(t, "../out", at("in/escape"))
		with := func(name string, more map[string]any) map[string]any {
			params := map[string]any{"path": at("in/" + name), "root": at("in")}
			for key, value := range more {
				params[key] = value
			}
			return params
		}
		f.ok("files.write", with("dir/file", map[string]any{"data": encoded("text")}))
		f.ok("files.write", with("link", map[string]any{"data": encoded("T"), "offset": 0}))
		f.ok("files.chmod", with("link", map[string]any{"mode": 0o640}))
		points(t, at("in/link"), "dir/file")
		if data, _ := os.ReadFile(at("in/dir/file")); string(data) != "Text" {
			t.Fatalf("behind the link: %q", data)
		}
		if stat := f.ok("files.stat", with("link", nil)); stat["is_symlink"] != true || stat["mode"] != 0o640 {
			t.Fatalf("stat = %v", stat)
		}
		f.ok("files.rename", with("link", map[string]any{"target": at("in/moved")}))
		points(t, at("in/moved"), "dir/file")
		f.ok("files.remove", with("moved", nil))
		if _, err := os.Stat(at("in/dir/file")); err != nil {
			t.Fatal("removing the link removed the file")
		}
		for _, name := range []string{"escape", "escape/new", "../out/new"} {
			f.refused("files.write", with(name, map[string]any{"data": encoded("x")}), "outside_root")
			f.refused("files.touch", with(name, nil), "outside_root")
		}
		if left, _ := os.ReadDir(at("out")); len(left) != 0 {
			t.Fatalf("outside: %v", left)
		}
	})
}
