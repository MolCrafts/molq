package lifecycle

import (
	"runtime"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

// printing is a lifecycle whose program prints text for every call.
func printing(text string) Command {
	return Command{argv: []string{"sh", "-c", `cat >/dev/null; printf '%s' "$0"`, text}, config: map[string]any{}}
}

func TestAMalformedAnswerIsAskedAgain(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("lifecycle programs of this test need sh")
	}
	for name, text := range map[string]string{
		"nothing":       "",
		"trailing text": `{"result": {"state": "closed"}} bye`,
		"two answers":   `{"result": {"state": "closed"}}{"result": {"state": "closed"}}`,
		"wrong state":   `{"result": {"state": "gone"}}`,
		"no state":      `{"result": {}}`,
	} {
		if status, err := printing(text).Status(t.Context(), "id"); err == nil || !protocol.Transient(err) {
			t.Errorf("%s: %+v, %v", name, status, err)
		}
	}
	if status, err := printing(`{"result": {"state": "closed", "reason": "spot"}}`).Status(t.Context(), "id"); err != nil || status.State != Closed || status.Reason != "spot" {
		t.Fatalf("status = %+v, %v", status, err)
	}
}

func TestTheErrorOfAProgramKeepsItsOutcome(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("lifecycle programs of this test need sh")
	}
	err := printing(`{"error": {"kind": "NO_CREDIT", "message": "pay first", "outcome": "unknown", "context": {"balance": 0}}}`).Close(t.Context(), "id")
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "NO_CREDIT" || failure.Outcome != "unknown" || failure.Context["balance"] != 0.0 {
		t.Fatalf("err = %#v", err)
	}
}
