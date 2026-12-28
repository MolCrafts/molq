package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

func TestAStopLetsRunningCallsFinish(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cancel() // The signal arrives during the call.
		time.Sleep(200 * time.Millisecond)
		_, _ = io.WriteString(w, "done")
	})
	released := false
	ended := make(chan error, 1)
	go func() { ended <- listen(ctx, func() { released = true }, listener, handler) }()
	response, err := http.Get("http://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if body, err := io.ReadAll(response.Body); err != nil || string(body) != "done" {
		t.Fatalf("%q, %v", body, err)
	}
	if err := <-ended; err != nil || !released {
		t.Fatalf("%v, released %v", err, released)
	}
}

// A port that is taken is a fault of this moment and not of the command line.
func TestABusyPortIsNoWrongInput(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("HOME", t.TempDir())
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	err = run([]string{"serve", "--port", port, "--registry", filepath.Join(t.TempDir(), "registry.db")})
	if _, ok := err.(*protocol.Error); err == nil || ok {
		t.Fatalf("%v", err)
	}
}
