package protocol

import (
	"encoding/json"
	"testing"
)

func TestAReplyIsOneAnswer(t *testing.T) {
	var status struct{ State string }
	failure, err := ReadReply([]byte(`{"result": {"state": "opening"}}`+"\n"), "LifecycleReply", &status)
	if err != nil || failure != nil || status.State != "opening" {
		t.Fatalf("status = %+v, %v, %v", status, failure, err)
	}
	failure, err = ReadReply([]byte(`{"error": {"kind": "OUTCOME_UNKNOWN", "message": "cut off", "outcome": "unknown", "context": {"id": 1}}}`), "LifecycleReply", nil)
	if err != nil || failure == nil || failure.Kind != "OUTCOME_UNKNOWN" || failure.Outcome != "unknown" || failure.Context["id"] != 1.0 {
		t.Fatalf("failure = %+v, %v", failure, err)
	}
	for name, output := range map[string]string{
		"nothing":       "",
		"text":          "ready",
		"trailing text": `{"result": {"state": "opening"}} done`,
		"two answers":   `{"result": {"state": "opening"}}{"result": {"state": "closed"}}`,
		"both":          `{"result": {}, "error": {"kind": "X", "message": "", "outcome": "unknown", "context": {}}}`,
		"neither":       `{}`,
		"a bad error":   `{"error": {"kind": "X"}}`,
		"no connection": `{"result": {"state": "open"}}`,
	} {
		if failure, err := ReadReply([]byte(output), "LifecycleReply", &status); err == nil || failure != nil {
			t.Errorf("%s was accepted: %v", name, failure)
		}
	}
}

func TestUnmarshalKeepsLargeIntegersAndReadsOneDocument(t *testing.T) {
	var result map[string]any
	if err := Unmarshal([]byte(`{"id": 9007199254740993}`+"\n"), &result); err != nil || result["id"] != json.Number("9007199254740993") {
		t.Fatalf("%v, %v", result, err)
	}
	for _, text := range []string{`{} {}`, `{} x`, ``} {
		if err := Unmarshal([]byte(text), &result); err == nil {
			t.Errorf("%q was accepted", text)
		}
	}
}

func TestResultsAreCheckedApartFromParameters(t *testing.T) {
	contract := Current()
	good := map[string]any{"text": "", "next_offset": 0, "bytes_read": 0}
	if err := contract.ValidateResult("logs.read", good); err != nil {
		t.Fatal(err)
	}
	if err := contract.ValidateResult("logs.read", map[string]any{"text": ""}); err == nil {
		t.Fatal("an incomplete result was accepted")
	}
	if err := contract.Validate("logs.read", good); err == nil {
		t.Fatal("a result passed as parameters")
	}
	for _, method := range contract.Methods() {
		if _, err := contract.pointer("#/results/" + method); err != nil {
			t.Errorf("%s has no result schema: %v", method, err)
		}
	}
}

func TestExitCodesComeFromTheContract(t *testing.T) {
	for kind, code := range map[string]int{
		"INTERNAL_ERROR": 1, "INVALID_INPUT": 2, "CACHE_MISS": 3, "CONNECTION_TIMEOUT": 4,
		"IMAGE_BACKEND_UNAVAILABLE": 4, "WAIT_TIMEOUT": 6, "IMAGE_BUILD_REJECTED": 7, "CONFLICT": 10,
		"A_KIND_OF_THE_SITE": 1,
	} {
		if got := Current().ExitCode(kind); got != code {
			t.Errorf("%s exits with %d, want %d", kind, got, code)
		}
	}
}
