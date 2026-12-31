package serve

import (
	"encoding/json"
	"strings"
	"testing"
)

// readLogWhole reads a log the way clients do.
func readLogWhole(t *testing.T, log string, wanted int, final bool) string {
	t.Helper()
	var out strings.Builder
	for offset := 0; ; {
		limit := max(wanted, 4)
		data := []byte(log[offset:min(offset+limit, len(log))])
		chunk := logChunk(offset, wanted, data, final && len(data) < limit)
		read := chunk["bytes_read"].(int)
		if chunk["next_offset"] != offset+read {
			t.Fatalf("chunk = %v", chunk)
		}
		if read == 0 {
			return out.String()
		}
		encoded, _ := json.Marshal(chunk)
		if len(encoded) > 1<<20 {
			t.Fatalf("chunk of %d bytes", len(encoded))
		}
		var decoded map[string]any
		_ = json.Unmarshal(encoded, &decoded)
		out.WriteString(decoded["text"].(string))
		offset += read
	}
}

func TestLogChunksEndWithACharacter(t *testing.T) {
	log := "温度 27°C 🌡\nnext"
	for wanted := 1; wanted < 12; wanted++ {
		for _, final := range []bool{false, true} {
			if got := readLogWhole(t, log, wanted, final); got != log {
				t.Fatalf("limit %d: %q", wanted, got)
			}
		}
	}
	if chunk := logChunk(0, 5, []byte("温度"[:5]), false); chunk["text"] != "温" || chunk["next_offset"] != 3 {
		t.Fatalf("chunk = %v", chunk)
	}
	if got := readLogWhole(t, "a\xff\xfeb", 1, false); got != "a\uFFFD\uFFFDb" {
		t.Fatalf("invalid bytes: %q", got)
	}
	// The rest of a character may still be written, but not after the end.
	if got := readLogWhole(t, "ok温"[:4], 9, false); got != "ok" {
		t.Fatalf("running: %q", got)
	}
	if got := readLogWhole(t, "ok温"[:4], 9, true); !strings.HasPrefix(got, "ok\uFFFD") {
		t.Fatalf("ended: %q", got)
	}
}

func TestLogOfNULsFitsIntoAFrame(t *testing.T) {
	log := strings.Repeat("\x00", 300000)
	if got := readLogWhole(t, log, 262144, true); got != log {
		t.Fatalf("read %d of %d bytes", len(got), len(log))
	}
}
