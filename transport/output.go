package transport

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync/atomic"

	"github.com/MolCrafts/molq/protocol"
)

// abridgedLimit bounds each stream of an abridged command. Escaped as JSON it
// still fits into one RPC frame, whatever the bytes are.
const abridgedLimit = 131072

type abridgeKey struct{}

// Abridge lets the commands of this context write as much as they like: of a
// long output only the start and the end are kept. Without it a command that
// exceeds the bound is stopped, because half an answer would be misread.
func Abridge(ctx context.Context) context.Context {
	return context.WithValue(ctx, abridgeKey{}, true)
}

// capture collects one output stream of a command.
type capture interface {
	io.Writer
	Bytes() []byte
}

func captures(ctx context.Context, exceeded *atomic.Bool, cancel context.CancelFunc) (stdout, stderr capture) {
	if ctx.Value(abridgeKey{}) != nil {
		return &endsWriter{}, &endsWriter{}
	}
	return limitWriter{&bytes.Buffer{}, exceeded, cancel}, limitWriter{&bytes.Buffer{}, exceeded, cancel}
}

// limitWriter stops the command when its output exceeds the bound. The buffer is
// not embedded: io.Copy would use its ReadFrom and pass by the bound.
type limitWriter struct {
	buf      *bytes.Buffer
	exceeded *atomic.Bool
	cancel   context.CancelFunc
}

func (w limitWriter) Write(p []byte) (int, error) {
	if w.buf.Len()+len(p) > outputLimit {
		w.exceeded.Store(true)
		w.cancel()
		return 0, protocol.Fail("PARTIAL_FAILURE", "Command output exceeds bounded frame size", map[string]any{"limit": outputLimit})
	}
	return w.buf.Write(p)
}

func (w limitWriter) Bytes() []byte { return w.buf.Bytes() }

// endsWriter keeps the first and the last half of the bound.
type endsWriter struct {
	head, tail []byte
	dropped    int
}

func (w *endsWriter) Write(p []byte) (int, error) {
	const half = abridgedLimit / 2
	written := len(p)
	room := min(half-len(w.head), len(p))
	w.head = append(w.head, p[:room]...)
	w.tail = append(w.tail, p[room:]...)
	if len(w.tail) > 2*half { // Trimmed now and then, not at every write.
		w.trim(half)
	}
	return written, nil
}

func (w *endsWriter) trim(keep int) {
	if extra := len(w.tail) - keep; extra > 0 {
		w.dropped += extra
		w.tail = append(w.tail[:0], w.tail[extra:]...)
	}
}

func (w *endsWriter) Bytes() []byte {
	w.trim(abridgedLimit / 2)
	out := bytes.Clone(w.head)
	if w.dropped > 0 {
		out = fmt.Appendf(out, "\n[... %d bytes left out ...]\n", w.dropped)
	}
	return append(out, w.tail...)
}
