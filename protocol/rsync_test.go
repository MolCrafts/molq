package protocol

import (
	"reflect"
	"testing"
)

func TestSplitRsyncArgsAttachesValues(t *testing.T) {
	options, operands, err := SplitRsyncArgs([]string{"-aB4096", "--exclude", "x", "--include=y", "-Tdir", "src", "--", "-odd", "dst"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(options, []string{"-a", "--block-size=4096", "--exclude=x", "--include=y", "--temp-dir=dir"}) {
		t.Fatalf("options = %#v", options)
	}
	if !reflect.DeepEqual(operands, []string{"src", "-odd", "dst"}) {
		t.Fatalf("operands = %#v", operands)
	}
	if _, _, err := SplitRsyncArgs([]string{"--exclude"}); err == nil {
		t.Fatal("dangling value option accepted")
	}
}

func TestCheckRsyncOption(t *testing.T) {
	for _, ok := range []string{"-a", "-avzh", "--delete", "--exclude=build/", "-f- *.o", "--info=progress2", "--backup", "--partial", "--compress", "--checksum", "--group", "--no-perms"} {
		if err := CheckRsyncOption(ok); err != nil {
			t.Fatalf("%q rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{"--", "a", "-", "--exclude", "-f", "-e", "-aessh", "--rsh=ssh", "--rsync-path=x", "-Mx", "--daemon", "--server", "-a\n",
		// getopt_long, which openrsync uses, accepts any unambiguous beginning.
		"--rs=ssh", "--rsync-p=x", "--remote=x", "--serv", "--exclud", "--exclud=x", "--backup-d=/x"} {
		if err := CheckRsyncOption(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func TestScopedRsyncOptionsNameNoOtherPath(t *testing.T) {
	for _, ok := range []string{"-a", "-b", "--delete", "--exclude=build/", "--filter=- *.o", "-f+ */", "--suffix=~", "--partial", "--info=progress2", "--max-size=1m"} {
		if err := CheckScopedRsyncOption(ok); err != nil {
			t.Errorf("%q rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{
		"--backup-dir=/x", "--backup-dir=in", "--log-file=x", "--write-batch=x", "--only-write-batch=x", "--read-batch=x",
		"--link-dest=x", "--compare-dest=x", "--copy-dest=x", "--partial-dir=x", "--temp-dir=x", "-Tx", "-aT/x",
		"--files-from=x", "--include-from=x", "--exclude-from=x", "--filter=merge /x", "--filter=. /x", "-f: .rules",
		"--filter=dir-merge,- x", "-F", "-aFF",
	} {
		if err := CheckScopedRsyncOption(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
