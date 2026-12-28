package main

import (
	"runtime"
	"strings"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

func TestImageProgramAnswers(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("image programs of this test need sh")
	}
	answer := func(text string) (any, error) {
		return runImageProgram([]string{"sh", "-c", `cat >/dev/null; printf '%s' "$0"`, text}, map[string]any{}, true)
	}
	digest := "r.io/me/x@sha256:" + strings.Repeat("a", 64)
	if result, err := answer(`{"result": {"reference": "` + digest + `"}}`); err != nil || mapValue(result)["reference"] != digest {
		t.Fatalf("result = %v, %v", result, err)
	}
	for text, kind := range map[string]string{
		"": "IMAGE_BACKEND_UNAVAILABLE",
		`{"result": {"reference": "` + digest + `"}} done`: "IMAGE_BACKEND_UNAVAILABLE",
		`{"result": {"image": "r.io/me/x:1"}}`:             "IMAGE_BACKEND_UNAVAILABLE",
		`{"error": "no"}`:                                  "IMAGE_BACKEND_UNAVAILABLE",
		`{"result": {"reference": "r.io/me/x:1"}}`:         "IMAGE_REFERENCE_INVALID",
		`{"result": {}}`:                                   "IMAGE_REFERENCE_INVALID",
		`{"error": {"kind": "IMAGE_BUILD_FAILED", "message": "", "outcome": "applied", "context": {}}}`: "IMAGE_BUILD_FAILED",
	} {
		_, err := answer(text)
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != kind || (kind == "IMAGE_BUILD_FAILED" && failure.Outcome != "applied") {
			t.Errorf("%s: %#v", text, err)
		}
	}
}
