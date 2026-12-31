package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// FileReasons names the exit codes with which a file script on the target
// refuses a request before it changes anything.
var FileReasons = map[int]string{
	2: "not_found", 13: "outside_root", 17: "exists", 20: "not_directory", 21: "is_directory", 39: "not_empty",
}

const (
	unchangedExit = 65 // A script gave up before it changed anything.
	remoteTimeout = 30 * time.Second
)

const readScript = `p=$1; case "$p" in /*) ;; *) p=./$p;; esac
[ -e "$p" ] || exit 2; [ -d "$p" ] && exit 21; [ -f "$p" ] || exit 65
exec dd if="$p" bs="$2" skip="$3" count="$4"`

// writeScript first stages all of the input. A connection that breaks looks like
// the end of the input, so the size decides whether it is complete. A new file
// follows the umask; a replaced one keeps its mode, and its owner and group where
// the account may set them. Another group gets no more than others have.
const writeScript = `p=$1; size=$2; case "$p" in /*) ;; *) p=./$p;; esac
if [ -d "$p" ]; then exit 21; fi
if [ -e "$p" ] && [ ! -f "$p" ]; then exit 65; fi
mkdir -p -- "$(dirname -- "$p")" || exit 65
if [ -n "$4" ]; then t=$(mktemp "${TMPDIR:-/tmp}/molq-write.XXXXXXXX") || exit 65; else t=$p.$3.tmp; fi
trap 'rm -f -- "$t"' EXIT
trap 'exit 65' HUP INT TERM
mask=$(umask); umask 077
cat > "$t" && [ "$(wc -c < "$t" | tr -d '[:space:]')" = "$size" ] || exit 65
umask "$mask"
if [ -n "$4" ]; then trap 'exit 1' HUP INT TERM; dd if="$t" of="$p" bs="$4" seek="$5" conv=notrunc || exit 1; exit 0; fi
if [ -f "$p" ]; then
 set -- $(LC_ALL=C ls -ldnL -- "$p")
 mode=$(printf '%s\n' "$1" | sed 's/^.\(...\)\(...\)\(...\).*/u=\1,g=\2,o=\3/;s/-//g;s/[st]/x/g;s/[ST]//g')
 chown "$3:$4" "$t" 2>/dev/null || chgrp "$4" "$t" 2>/dev/null || mode=$mode,g=o
 chmod "$mode" "$t" || exit 65
else chmod "$(printf '%o' $(( 0666 & ~0$mask )))" "$t" || exit 65; fi
trap 'exit 1' HUP INT TERM # From here on nobody can say what was done.
mv -f -- "$t" "$p" || exit 1`

func readRemote(ctx context.Context, s Transport, path string, offset, limit int) ([]byte, error) {
	if offset < 0 || limit < 0 || limit > fileChunkLimit {
		return nil, protocol.Fail("INVALID_INPUT", "Invalid target file range", nil)
	}
	if limit == 0 {
		return []byte{}, nil
	}
	// Read an aligned window using only portable dd operands. Slice the
	// leading/trailing blocks locally to retain exact byte offset semantics.
	blockSize := min(fileBlockSize, limit)
	prefix := offset % blockSize
	blocks := (prefix + limit + blockSize - 1) / blockSize
	result, err := s.Run(ctx, []string{"sh", "-c", readScript, "sh", path,
		strconv.Itoa(blockSize), strconv.Itoa(offset / blockSize), strconv.Itoa(blocks)}, remoteTimeout, nil, false)
	if err != nil {
		return nil, err
	}
	if result.ReturnCode != 0 {
		return nil, remoteFailure("Cannot read remote target file", path, "not_applied", result)
	}
	start := min(prefix, len(result.Stdout))
	end := min(start+limit, len(result.Stdout))
	return result.Stdout[start:end], nil
}

func writeRemote(ctx context.Context, s Transport, path string, data []byte, offset *int) error {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	args := []string{"sh", "-c", writeScript, "sh", path, strconv.Itoa(len(data)), hex.EncodeToString(nonce[:])}
	if offset != nil {
		if *offset < 0 {
			return protocol.Fail("INVALID_INPUT", "Invalid target file offset", nil)
		}
		blockSize := 1
		if *offset%fileBlockSize == 0 {
			blockSize = fileBlockSize
		}
		args = append(args, strconv.Itoa(blockSize), strconv.Itoa(*offset/blockSize))
	}
	result, err := s.Run(ctx, args, remoteTimeout, data, true)
	if err != nil {
		if failure, ok := err.(*protocol.Error); ok && failure.Context["dispatched"] == true {
			return protocol.FailOutcome("OUTCOME_UNKNOWN", "Target file write outcome is uncertain", "unknown", failure.Context)
		}
		return err
	}
	if result.ReturnCode != 0 {
		return remoteFailure("Cannot write remote target file", path, "unknown", result)
	}
	return nil
}

// remoteFailure reads the exit code of a file script. outcome is for a code that
// says nothing about what was done.
func remoteFailure(message, path, outcome string, result Result) error {
	context := map[string]any{"path": path, "returncode": result.ReturnCode}
	reason, known := FileReasons[result.ReturnCode]
	if known {
		context["reason"] = reason
	} else {
		context["stderr"] = protocol.Text(result.Stderr[max(0, len(result.Stderr)-2048):])
	}
	if known || result.ReturnCode == unchangedExit {
		outcome = "not_applied"
	}
	return protocol.FailOutcome("FILE_UNAVAILABLE", message, outcome, context)
}
