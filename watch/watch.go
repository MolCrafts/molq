// Package watch periodically asks serve for changes and delivers notifications.
package watch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// Options is one watch pass. Zero interval means five seconds.
type Options struct {
	Interval      time.Duration
	Clusters      []string
	ProjectRoot   string
	NerveEndpoint string
	Once          bool
	Out           io.Writer
}

// Caller is the public RPC client that watch asks through.
type Caller interface {
	CallContext(context.Context, string, map[string]any) (any, error)
}

// ReportedError marks a failure already emitted to the output stream.
// CLI callers use it to choose an exit status without printing it twice.
type ReportedError struct{ Err error }

func (e *ReportedError) Error() string { return e.Err.Error() }
func (e *ReportedError) Unwrap() error { return e.Err }

// Run calls jobs.observe on the serve process at every interval. Notification
// failure does not change submitted work.
func Run(ctx context.Context, service Caller, options Options) error {
	if options.Interval <= 0 {
		options.Interval = 5 * time.Second
	}
	if options.Out == nil {
		options.Out = io.Discard
	}
	send, stop := notifications(ctx, options.NerveEndpoint)
	defer stop()
	w := &watcher{service: service, options: options, send: send, clusters: map[string]*cluster{}}
	backoff := options.Interval
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		failure, err := w.sample(ctx)
		if err != nil {
			return err
		}
		if options.Once {
			if failure != nil {
				return &ReportedError{Err: failure}
			}
			return nil
		}
		wait := options.Interval
		if failure != nil {
			wait, backoff = backoff, nextBackoff(backoff, options.Interval)
		} else {
			backoff = options.Interval
		}
		if !sleep(ctx, wait) {
			return ctx.Err()
		}
	}
}

// watcher keeps between two samples what has been said already, so that every
// condition is printed when it changes and not at every sample.
type watcher struct {
	service  Caller
	options  Options
	send     func(map[string]any)
	listing  string // The failure of clusters.list that was printed last.
	clusters map[string]*cluster
}

// maxParts bounds the answers about one cluster in one sample.
const maxParts = 8

type cluster struct {
	cursor   string
	failure  string
	resync   bool
	coverage string
}

// sample asks about every cluster once. failure is the first error of a call; it
// is printed already. err means that nothing can be printed any more.
func (w *watcher) sample(ctx context.Context) (failure, err error) {
	names := w.options.Clusters
	if len(names) == 0 {
		listed, failure := w.service.CallContext(ctx, "clusters.list", map[string]any{})
		if failure != nil {
			return failure, reportError(w.options.Out, &w.listing, failure)
		}
		w.listing = ""
		for _, item := range mapList(listed) {
			names = append(names, stringField(item["name"]))
		}
	}
	for _, name := range names {
		known := w.clusters[name]
		if known == nil {
			known = &cluster{}
			w.clusters[name] = known
		}
		failed, err := w.observe(ctx, name, known)
		if err != nil {
			return nil, err
		}
		if failure == nil {
			failure = failed
		}
	}
	return failure, nil
}

// observe samples one cluster and prints what changed. A long list of changes
// comes in parts, and the next cursor confirms the last one, so it asks on while
// there are any. What is left after maxParts waits for the next sample: on a
// cluster that never rests, the interval still counts.
func (w *watcher) observe(ctx context.Context, name string, known *cluster) (failure, err error) {
	for part := 0; part < maxParts; part++ {
		params := map[string]any{"cluster": name, "changes_only": true}
		if w.options.ProjectRoot != "" {
			params["project_root"] = w.options.ProjectRoot
		}
		if known.cursor != "" {
			params["cursor"] = known.cursor
		}
		observed, failure := w.service.CallContext(ctx, "jobs.observe", params)
		if failure != nil {
			return failure, reportError(w.options.Out, &known.failure, failure)
		}
		known.failure = ""
		body, _ := observed.(map[string]any)
		changes := mapList(body["changes"])
		if err := w.report(name, known, body, changes); err != nil {
			return nil, err
		}
		if len(changes) == 0 {
			break
		}
	}
	return nil, nil
}

// report prints one answer.
func (w *watcher) report(name string, known *cluster, body map[string]any, changes []map[string]any) error {
	// The first baseline is no news. A later one hides what happened before it.
	resync := body["resync"] == true && known.cursor != ""
	if resync && !known.resync {
		if err := writeEvent(w.options.Out, "watch.resync", map[string]any{"cluster": name}); err != nil {
			return err
		}
	}
	known.resync, known.cursor = resync, stringField(body["cursor"])
	if err := w.reportCoverage(name, known, body["coverage"]); err != nil {
		return err
	}
	for _, change := range changes {
		if err := writeEvent(w.options.Out, "events", change); err != nil {
			return err
		}
		w.send(change)
	}
	return nil
}

// reportCoverage says when a part of the cluster stops answering, because no
// change is reported meanwhile, and when all of it answers again.
func (w *watcher) reportCoverage(name string, known *cluster, value any) error {
	coverage, _ := value.(map[string]any)
	failures := mapList(coverage["errors"])
	signature := ""
	if coverage["complete"] == false {
		signature = "incomplete"
		for _, failure := range failures {
			signature += "\n" + signatureOf(failure)
		}
	}
	if signature == known.coverage {
		return nil
	}
	known.coverage = signature
	return writeEvent(w.options.Out, "watch.coverage", map[string]any{
		"cluster": name, "complete": signature == "", "errors": append([]map[string]any{}, failures...),
	})
}

// Notifications run independently of sampling. A slow recipient may lose
// notifications when the finite queue fills; observed events remain on Out.
func notifications(parent context.Context, endpoint string) (func(map[string]any), func()) {
	if endpoint == "" {
		return func(map[string]any) {}, func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	queue := make(chan map[string]any, 128)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-queue:
				if !ok {
					return
				}
				notify(ctx, endpoint, event)
			}
		}
	}()
	return func(event map[string]any) {
			select {
			case queue <- event:
			default:
			}
		}, func() {
			close(queue)
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-done:
			case <-parent.Done():
			case <-timer.C:
			}
			cancel()
			<-done
		}
}

func mapList(value any) []map[string]any {
	switch items := value.(type) {
	case []map[string]any:
		return items
	case []any:
		out := make([]map[string]any, 0, len(items))
		for _, item := range items {
			if event, ok := item.(map[string]any); ok {
				out = append(out, event)
			}
		}
		return out
	default:
		return nil
	}
}

func writeEvent(out io.Writer, method string, params map[string]any) error {
	encoded, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(encoded))
	return err
}

// reportError prints an error unless it is the one printed last.
func reportError(out io.Writer, last *string, err error) error {
	data := map[string]any{"message": err.Error()}
	if item, ok := err.(*protocol.Error); ok {
		data = item.Data()
	}
	signature := signatureOf(data)
	if *last == signature {
		return nil
	}
	*last = signature
	return writeError(out, err)
}

// signatureOf tells two errors apart. The detail does not count: it can name a
// port or a time that differs at every attempt.
func signatureOf(data map[string]any) string {
	data = maps.Clone(data)
	if context, ok := data["context"].(map[string]any); ok {
		context = maps.Clone(context)
		delete(context, "detail")
		data["context"] = context
	}
	encoded, _ := json.Marshal(data)
	return string(encoded)
}

func writeError(out io.Writer, err error) error {
	item, ok := err.(*protocol.Error)
	if !ok {
		item = protocol.Fail("INTERNAL_ERROR", err.Error(), nil)
	}
	encoded, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": nil,
		"error": map[string]any{"code": -32000, "message": item.Error(), "data": item.Data()},
	})
	_, writeErr := fmt.Fprintln(out, string(encoded))
	return writeErr
}

func notify(parent context.Context, endpoint string, event map[string]any) {
	if endpoint == "" {
		return
	}
	body, err := json.Marshal(event)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 65536))
	_ = response.Body.Close()
}

func sleep(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextBackoff(current, interval time.Duration) time.Duration {
	next := current * 2
	limit := interval * 8
	if limit < time.Minute {
		limit = time.Minute
	}
	if next > limit {
		return limit
	}
	return next
}

func stringField(value any) string {
	text, _ := value.(string)
	return text
}
