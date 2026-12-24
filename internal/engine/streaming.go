package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	streamStdin  = byte(0)
	streamStdout = byte(1)
	streamStderr = byte(2)

	multiplexedStream = "application/vnd.docker.multiplexed-stream"
	rawStream         = "application/vnd.docker.raw-stream"

	// eventHistoryLimit mirrors the Docker daemon's 256-entry event retention
	// ring used to replay docker events --since/--until.
	eventHistoryLimit = 256
)

// validAlias restricts network aliases to DNS labels. Allowing dots or
// uppercase would let an alias escape the scoped <alias>.<domain> namespace or
// collide with cluster DNS names, so dink keeps aliases to the same shape as
// Compose service names.
func validAlias(value string) bool {
	return len(validation.IsDNS1123Label(value)) == 0
}

func (e *Engine) emit(kind, action, id string, attributes map[string]string) {
	if attributes == nil {
		attributes = map[string]string{}
	}
	now := time.Now().UTC()
	event := Event{
		Type: kind, Action: action, Status: action, ID: id, Scope: "local",
		Actor: EventActor{ID: id, Attributes: attributes},
		Time:  now.Unix(), TimeNano: now.UnixNano(),
	}
	e.eventMu.Lock()
	defer e.eventMu.Unlock()
	if len(e.eventHistory) == eventHistoryLimit {
		copy(e.eventHistory, e.eventHistory[1:])
		e.eventHistory[eventHistoryLimit-1] = event
	} else {
		e.eventHistory = append(e.eventHistory, event)
	}
	for subscriber := range e.events {
		select {
		case subscriber <- event:
		default:
			// Slow event consumers drop events rather than blocking the engine.
		}
	}
}

// emitContainer records a container event with Docker's actor attributes:
// the name and image plus the container's labels. Docker copies labels into
// the event attributes, which is what a --filter label=... query matches.
// Extra values, such as a signal or old name, take precedence.
func (e *Engine) emitContainer(action string, c ContainerRecord, extra map[string]string) {
	attributes := make(map[string]string, len(c.Config.Labels)+len(extra)+2)
	for key, value := range c.Config.Labels {
		attributes[key] = value
	}
	if c.Config.Image != "" {
		attributes["image"] = c.Config.Image
	}
	if c.Name != "" {
		attributes["name"] = c.Name
	}
	for key, value := range extra {
		attributes[key] = value
	}
	e.emit("container", action, c.ID, attributes)
}

func (e *Engine) subscribeEvents() chan Event {
	subscriber := make(chan Event, 128)
	e.eventMu.Lock()
	e.events[subscriber] = struct{}{}
	e.eventMu.Unlock()
	return subscriber
}

// subscribeEventsWithHistory atomically snapshots the retained event ring and
// registers a live subscriber. Taking both under eventMu guarantees that every
// event is either in the snapshot or delivered on the channel, never both, so a
// --since replay cannot duplicate or skip an event that races with the
// subscribe.
func (e *Engine) subscribeEventsWithHistory() ([]Event, chan Event) {
	subscriber := make(chan Event, 128)
	e.eventMu.Lock()
	history := make([]Event, len(e.eventHistory))
	copy(history, e.eventHistory)
	e.events[subscriber] = struct{}{}
	e.eventMu.Unlock()
	return history, subscriber
}

func (e *Engine) unsubscribeEvents(subscriber chan Event) {
	e.eventMu.Lock()
	delete(e.events, subscriber)
	e.eventMu.Unlock()
}

func (e *Engine) eventsHandler(w http.ResponseWriter, r *http.Request) error {
	filters, err := parseFilters(r)
	if err != nil {
		return err
	}
	query := r.URL.Query()
	var since time.Time
	if value := query.Get("since"); value != "" {
		since, err = parseDockerTime(value)
		if err != nil {
			return fail(400, "invalid since timestamp")
		}
	}
	var until time.Time
	if value := query.Get("until"); value != "" {
		until, err = parseDockerTime(value)
		if err != nil {
			return fail(400, "invalid until timestamp")
		}
	}
	if !until.IsZero() && until.Before(since) {
		return fail(400, "`since` time (%s) cannot be after `until` time (%s)", query.Get("since"), query.Get("until"))
	}
	now := time.Now()
	onlyPastEvents := !until.IsZero() && until.Before(now)

	// Replay retained events for --since/--until and then hand off to the live
	// subscription. Docker only replays the buffer when a time bound is given.
	history, subscriber := e.subscribeEventsWithHistory()
	defer e.unsubscribeEvents(subscriber)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
	_ = controller.Flush()
	encoder := json.NewEncoder(w)
	if !since.IsZero() || !until.IsZero() {
		sinceNano := since.UnixNano()
		untilNano := until.UnixNano()
		for _, event := range history {
			if !since.IsZero() && event.TimeNano < sinceNano {
				continue
			}
			if !until.IsZero() && event.TimeNano > untilNano {
				continue
			}
			if !matchEvent(event, filters) {
				continue
			}
			if err := encoder.Encode(event); err != nil {
				return nil
			}
		}
		_ = controller.Flush()
	}
	if onlyPastEvents {
		return nil
	}
	var deadline <-chan time.Time
	if !until.IsZero() {
		timer := time.NewTimer(time.Until(until))
		defer timer.Stop()
		deadline = timer.C
	}
	for {
		select {
		case <-r.Context().Done():
			return nil
		case <-deadline:
			return nil
		case event := <-subscriber:
			if !matchEvent(event, filters) {
				continue
			}
			if !until.IsZero() && event.TimeNano > until.UnixNano() {
				continue
			}
			if err := encoder.Encode(event); err != nil {
				return nil
			}
			_ = controller.Flush()
		}
	}
}

// parseDockerTime accepts the encodings the Docker CLI sends for
// --since/--until on logs and events: an RFC3339 timestamp or a Unix
// timestamp. The CLI converts a user-supplied RFC3339 value into
// "seconds.nanoseconds" before putting it on the query string (for example
// since=1767225602.123456789), so the fractional form must parse without
// losing nanosecond precision.
func parseDockerTime(value string) (time.Time, error) {
	if parsed, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return parsed, nil
	}
	seconds, nanos, err := parseUnixTimestamp(value)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(seconds, nanos), nil
}

// parseUnixTimestamp mirrors docker/api/types/time.ParseTimestamp: an
// optional fractional part with up to nanosecond precision. Integer seconds
// and fractional seconds are both accepted; the fraction is padded on the
// right so "1.5" means 500ms.
func parseUnixTimestamp(value string) (int64, int64, error) {
	secondsPart, fractionPart, hasFraction := strings.Cut(value, ".")
	seconds, err := strconv.ParseInt(secondsPart, 10, 64)
	if err != nil {
		return 0, 0, err
	}
	if !hasFraction {
		return seconds, 0, nil
	}
	if fractionPart == "" {
		return 0, 0, fmt.Errorf("empty fractional seconds")
	}
	if len(fractionPart) > 9 {
		return 0, 0, fmt.Errorf("too many fractional digits")
	}
	nanos, err := strconv.ParseInt(fractionPart, 10, 64)
	if err != nil {
		return 0, 0, err
	}
	for digits := len(fractionPart); digits < 9; digits++ {
		nanos *= 10
	}
	return seconds, nanos, nil
}

type frameWriter struct {
	writer io.Writer
	stream byte
	mutex  *sync.Mutex
}

func (f frameWriter) Write(payload []byte) (int, error) {
	if len(payload) == 0 {
		return 0, nil
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	header := [8]byte{f.stream, 0, 0, 0, byte(len(payload) >> 24), byte(len(payload) >> 16), byte(len(payload) >> 8), byte(len(payload))}
	if _, err := f.writer.Write(header[:]); err != nil {
		return 0, err
	}
	return f.writer.Write(payload)
}

type streamPair struct {
	stdout io.Writer
	stderr io.Writer
}

func newStreamPair(w io.Writer, tty bool) streamPair {
	if tty {
		return streamPair{stdout: w, stderr: w}
	}
	mutex := &sync.Mutex{}
	return streamPair{
		stdout: frameWriter{writer: w, stream: streamStdout, mutex: mutex},
		stderr: frameWriter{writer: w, stream: streamStderr, mutex: mutex},
	}
}

func containerIsTTY(c ContainerRecord) bool { return c.Config.Tty }

func (e *Engine) runningPod(ctx context.Context, c ContainerRecord) (*core.Pod, error) {
	pod, err := e.podFor(ctx, c)
	if err != nil {
		return nil, err
	}
	if pod == nil || !e.stateFor(ctx, c, pod).Running {
		return nil, fail(409, "container %s is not running", c.Name)
	}
	if pod.UID == "" {
		return nil, fail(409, "container %s has no stable Kubernetes UID", c.Name)
	}
	return pod, nil
}

// retainedPod resolves the owned Pod that still backs a container after its
// process exits. Logs remain readable from a terminated Kubernetes container
// while the Pod exists, so unlike attach and exec this path must not require
// a running process. Ownership and identity checks stay identical.
func (e *Engine) retainedPod(ctx context.Context, c ContainerRecord) (*core.Pod, error) {
	pod, err := e.podFor(ctx, c)
	if err != nil {
		return nil, err
	}
	if pod == nil {
		return nil, fail(409, "container %s logs are unavailable because its Kubernetes pod was deleted", c.Name)
	}
	if pod.UID == "" {
		return nil, fail(409, "container %s has no stable Kubernetes UID", c.Name)
	}
	if !podHasContainer(pod, c.kubeContainer()) {
		return nil, fail(409, "container %s is not part of the retained Kubernetes pod", c.Name)
	}
	return pod, nil
}

func (e *Engine) containerLogs(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.retainedPod(r.Context(), c)
	if err != nil {
		// The backing Pod is gone. If a bounded tail was captured when the
		// container stopped, serve that instead of failing. Ownership and
		// identity have already been verified by findContainer and the
		// record is scope-checked, so this never fabricates output.
		if retainedTailAvailable(c) {
			return e.serveRetainedLogs(w, r, c)
		}
		return err
	}
	tty := containerIsTTY(c)
	options, err := parseStoredLogOptions(r)
	if err != nil {
		return err
	}
	// Filtering by --since/--until needs timestamps even when the client did
	// not ask to see them; kubelet can only select by whole seconds, so the
	// exact nanosecond boundary is applied here after the stream arrives.
	filterTime := !options.Since.IsZero() || !options.Until.IsZero()
	streamOptions := options
	if filterTime {
		streamOptions.Timestamps = true
	}
	logCtx := r.Context()
	if options.Follow && !options.Until.IsZero() && time.Until(options.Until) > 0 {
		var cancel context.CancelFunc
		logCtx, cancel = context.WithDeadline(logCtx, options.Until)
		defer cancel()
	}
	stream, err := e.runtime.Logs(logCtx, pod.Name, pod.UID, c.kubeContainer(), streamOptions)
	if err != nil {
		return err
	}
	defer stream.Close()
	contentType := rawStream
	if !tty {
		contentType = multiplexedStream
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(http.StatusOK)
	output := newStreamPair(w, tty)
	if filterTime {
		return writeFilteredLogs(stream, output, options)
	}
	controller := http.NewResponseController(w)
	buffer := make([]byte, 32*1024)
	for {
		read, readErr := stream.Read(buffer)
		if read > 0 {
			if _, writeErr := output.stdout.Write(buffer[:read]); writeErr != nil {
				return nil
			}
			_ = controller.Flush()
		}
		if readErr != nil {
			return nil
		}
	}
}

func (e *Engine) containerAttach(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	endAttach := e.beginAttach(c.ID)
	defer endAttach()
	// docker run/start (and therefore Compose run) opens the attach stream
	// before starting the container. Inspect the current state only to pick
	// the right output source; the Pod may legitimately not exist yet.
	initial, err := e.podFor(r.Context(), c)
	if err != nil {
		return err
	}
	initiallyRunning := initial != nil && e.stateFor(r.Context(), c, initial).Running
	tty := containerIsTTY(c)
	connection, buffered, err := hijackConnection(w)
	if err != nil {
		return err
	}
	defer connection.Close()
	if err := writeUpgrade(buffered, tty); err != nil {
		return nil
	}
	streamCtx, streamCancel := e.streamingContext(r.Context())
	defer streamCancel()
	output := newStreamPair(cancelOnErrorWriter{writer: connection, cancel: streamCancel}, tty)
	input := hijackedInput(connection, buffered)
	var resizeChannel <-chan TerminalSize
	if tty {
		queue := newResizeQueue()
		key := containerResizeKey(c.ID)
		e.registerResize(key, queue)
		defer e.unregisterResize(key, queue)
		resizeChannel = queue.channel()
	}
	return e.streamContainerAttach(streamCtx, r, c, initiallyRunning, input, output, tty, resizeChannel)
}

// streamContainerAttach owns the transport-independent attach lifecycle. The
// Docker hijacked endpoint and the WebSocket endpoint differ only in their
// upgraded connection and stream framing.
func (e *Engine) streamContainerAttach(ctx context.Context, r *http.Request, c ContainerRecord, initiallyRunning bool, input io.Reader, output streamPair, tty bool, resizeChannel <-chan TerminalSize) error {
	pod, err := e.waitForAttach(ctx, c.ID)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			e.logf("attach %s: %v", c.Name, err)
		}
		return nil
	}
	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()
	go e.cancelAttachWhenPodGone(sessionCtx, pod.Name, pod.UID, sessionCancel)

	stdin := queryTrue(r, "stdin")
	stdout := queryTrue(r, "stdout")
	stderr := queryTrue(r, "stderr")
	// For a container that was not running when attach was opened, wait for
	// start and then read the log stream from the beginning. A Kubernetes
	// attach can only connect once the Pod is running, which would otherwise
	// race with and lose the first output of a short-lived Compose run. The
	// logs API also follows a container that exits immediately after start.
	useLogs := queryTrue(r, "logs") || !initiallyRunning
	if useLogs {
		if stdin {
			go e.attachStdin(sessionCtx, pod, c.kubeContainer(), input, tty, resizeChannel)
		}
		if stdout || stderr {
			// Kubernetes log streams do not carry per-stream headers, so
			// combined output is emitted on the stdout stream. This is a
			// documented limitation of the Kubernetes backend.
			if err := e.copyAttachLogs(sessionCtx, pod, c.kubeContainer(), output.stdout); err != nil && !errors.Is(err, context.Canceled) {
				e.logf("attach logs %s: %v", c.Name, err)
			}
		}
		return nil
	}

	if !stdin {
		input = nil
	}
	err = e.runtime.Attach(sessionCtx, AttachRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
		Stdin: stdin, Stdout: stdout, Stderr: stderr,
		Tty: tty, In: input, Out: output.stdout, Err: output.stderr,
		Resize: resizeChannel,
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		e.logf("attach %s: %v", c.Name, err)
	}
	return nil
}

// cancelAttachWhenPodGone stops a hijacked attach/log stream when its exact
// Kubernetes Pod disappears. Kubelet can leave a followed log response open
// while the Pod is being deleted; without this cancellation an accepted
// docker/Compose attach could remain blocked long after auto-remove finishes.
func (e *Engine) cancelAttachWhenPodGone(ctx context.Context, podName string, podUID types.UID, cancel context.CancelFunc) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		current, err := e.client.CoreV1().Pods(e.namespace).Get(ctx, podName, meta.GetOptions{})
		if apierrors.IsNotFound(err) || (err == nil && current.UID != podUID) {
			cancel()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// waitForAttach waits for the owned Pod created by a concurrent start. Attach
// itself is read-only and must never take the engine mutation lock.
func (e *Engine) waitForAttach(ctx context.Context, id string) (*core.Pod, error) {
	timeout := time.NewTimer(5 * time.Minute)
	defer timeout.Stop()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	seenPodUID := types.UID("")
	for {
		_, c, err := e.findContainer(ctx, id)
		if err != nil {
			if statusOf(err) == http.StatusNotFound {
				return nil, fail(409, "container %s was removed before it could be attached", id)
			}
			return nil, err
		}
		pod, err := e.podFor(ctx, c)
		if err != nil {
			return nil, err
		}
		if pod != nil && pod.UID != "" {
			if seenPodUID != "" && pod.UID != seenPodUID {
				return nil, fail(409, "Kubernetes pod identity changed while waiting for container attach")
			}
			seenPodUID = pod.UID
			status := podContainerStatus(pod, c.kubeContainer())
			if status != nil && (status.State.Running != nil || status.State.Terminated != nil) {
				return pod, nil
			}
			if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
				return pod, nil
			}
		} else if seenPodUID != "" {
			return nil, fail(409, "Kubernetes pod for container %s disappeared while waiting for attach", c.Name)
		}
		// A stopped record is not terminal here: docker start -a and
		// docker restart -a attach before the replacement Pod exists, so the
		// request must keep waiting. Auto-remove removes the record itself,
		// which the 404 check above reports promptly.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout.C:
			return nil, fail(504, "timed out waiting for container to attach")
		case <-ticker.C:
		}
	}
}

// beginAttach registers an accepted attach request until its handler is
// completely finished. auto-remove uses this lease to avoid deleting the
// Kubernetes Pod while logs are still being drained for docker/Compose run.
// The returned function is idempotent so error paths can defer it safely.
func (e *Engine) beginAttach(id string) func() {
	e.attachMu.Lock()
	if e.attaches == nil {
		e.attaches = map[string]int{}
	}
	e.attaches[id]++
	e.attachMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			e.attachMu.Lock()
			defer e.attachMu.Unlock()
			remaining := e.attaches[id] - 1
			if remaining > 0 {
				e.attaches[id] = remaining
				return
			}
			delete(e.attaches, id)
			if done := e.attachDone[id]; done != nil {
				close(done)
				delete(e.attachDone, id)
			}
		})
	}
}

// waitForAttachDrain waits until no accepted attach request still holds a
// lease for the container. The caller supplies a bounded deadline because an
// abandoned client may keep a streaming connection open indefinitely.
func (e *Engine) waitForAttachDrain(ctx context.Context, id string) error {
	for {
		e.attachMu.Lock()
		if e.attaches[id] == 0 {
			e.attachMu.Unlock()
			return nil
		}
		if e.attachDone == nil {
			e.attachDone = map[string]chan struct{}{}
		}
		done := e.attachDone[id]
		if done == nil {
			done = make(chan struct{})
			e.attachDone[id] = done
		}
		e.attachMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
	}
}

func (e *Engine) copyAttachLogs(ctx context.Context, pod *core.Pod, container string, out io.Writer) error {
	stream, err := e.runtime.Logs(ctx, pod.Name, pod.UID, container, LogOptions{Follow: true, Tail: -1})
	if err != nil {
		return err
	}
	defer stream.Close()
	_, err = io.Copy(out, stream)
	return err
}

func (e *Engine) attachStdin(ctx context.Context, pod *core.Pod, container string, in io.Reader, tty bool, resize <-chan TerminalSize) {
	err := e.runtime.Attach(ctx, AttachRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: container,
		Stdin: true, Tty: tty, In: in, Resize: resize,
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		e.logf("attach stdin %s: %v", pod.Name, err)
	}
}

func hijackConnection(w http.ResponseWriter) (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return nil, nil, fail(500, "streaming is not supported by this HTTP server")
	}
	connection, buffered, err := hijacker.Hijack()
	if err != nil {
		return nil, nil, err
	}
	return connection, buffered, nil
}

func writeUpgrade(buffered *bufio.ReadWriter, tty bool) error {
	contentType := multiplexedStream
	if tty {
		contentType = rawStream
	}
	if _, err := fmt.Fprintf(buffered, "HTTP/1.1 101 UPGRADED\r\nContent-Type: %s\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n", contentType); err != nil {
		return err
	}
	return buffered.Flush()
}

// hijackedInput returns the post-upgrade input stream for a hijacked Docker
// API connection. net/http's connReader cancels the request context when a
// read returns EOF; Docker CLI clients call CloseWrite after sending stdin
// (for example `docker exec -i` with </dev/null), which would otherwise abort
// the in-flight Kubernetes stream before stdout is delivered. Drain only the
// bytes already buffered by net/http, then read the raw connection.
func hijackedInput(connection net.Conn, buffered *bufio.ReadWriter) io.Reader {
	if buffered == nil || buffered.Reader == nil {
		return connection
	}
	if bufferedBytes := buffered.Reader.Buffered(); bufferedBytes > 0 {
		return io.MultiReader(io.LimitReader(buffered.Reader, int64(bufferedBytes)), connection)
	}
	return connection
}

// streamingContext detaches a streaming request from net/http's connection
// context. A client stdin half-close must not cancel a Kubernetes stream, so
// cancellation is explicit: engine shutdown or an output write failure.
func (e *Engine) streamingContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	var shutdown <-chan struct{}
	if e != nil && e.ctx != nil {
		shutdown = e.ctx.Done()
	}
	if shutdown == nil {
		return ctx, cancel
	}
	go func() {
		select {
		case <-shutdown:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

type cancelOnErrorWriter struct {
	writer io.Writer
	cancel context.CancelFunc
}

func (w cancelOnErrorWriter) Write(payload []byte) (int, error) {
	written, err := w.writer.Write(payload)
	if err != nil {
		w.cancel()
	}
	return written, err
}

func (e *Engine) findExec(ctx context.Context, id string) (*core.ConfigMap, ExecRecord, error) {
	record, err := e.getRecord(ctx, "exec", id)
	if err != nil {
		if statusOf(err) == 404 {
			return nil, ExecRecord{}, fail(404, "No such exec instance: %s", id)
		}
		return nil, ExecRecord{}, err
	}
	var exec ExecRecord
	if err := json.Unmarshal([]byte(record.Data["record"]), &exec); err != nil {
		return nil, ExecRecord{}, err
	}
	return record, exec, nil
}

func (e *Engine) createExec(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	if e.stateFor(r.Context(), c, pod).Paused {
		return pausedExecConflict(c)
	}
	var request struct {
		AttachStdin  bool     `json:"AttachStdin"`
		AttachStdout bool     `json:"AttachStdout"`
		AttachStderr bool     `json:"AttachStderr"`
		Tty          bool     `json:"Tty"`
		Env          []string `json:"Env"`
		Cmd          []string `json:"Cmd"`
		WorkingDir   string   `json:"WorkingDir"`
		User         string   `json:"User"`
		Privileged   bool     `json:"Privileged"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if len(request.Cmd) == 0 {
		return fail(400, "exec command must not be empty")
	}
	if request.Privileged {
		return fail(400, "privileged exec is not supported")
	}
	for _, variable := range request.Env {
		name, _, ok := strings.Cut(variable, "=")
		if !ok || !validEnvName(name) {
			return fail(400, "exec environment variable names must match [A-Za-z_][A-Za-z0-9_]*")
		}
	}
	exec := ExecRecord{
		ID: newID(), ContainerID: c.ID, Created: time.Now().UTC(), Cmd: request.Cmd, Env: request.Env,
		WorkingDir: request.WorkingDir, User: request.User, Tty: request.Tty,
		AttachStdin: request.AttachStdin, AttachStdout: request.AttachStdout, AttachStderr: request.AttachStderr,
		ContainerName: c.Name, Image: c.Config.Image, Labels: c.Config.Labels,
	}
	if _, err := e.store(r.Context(), "exec", exec.ID, exec); err != nil {
		return err
	}
	e.emitContainer(execAction("exec_create", exec.Cmd), c, map[string]string{"execID": exec.ID})
	jsonResponse(w, 201, object{"Id": exec.ID})
	return nil
}

func (e *Engine) inspectExec(w http.ResponseWriter, r *http.Request) error {
	_, exec, err := e.findExec(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	exitCode := 0
	if exec.ExitCode != nil {
		exitCode = *exec.ExitCode
	}
	jsonResponse(w, 200, object{
		"ID": exec.ID, "Running": exec.Running, "ExitCode": exitCode, "ProcessConfig": object{
			"tty": exec.Tty, "entrypoint": "", "arguments": exec.Cmd, "privileged": false, "user": exec.User,
		},
		"OpenStdin": exec.AttachStdin, "OpenStdout": exec.AttachStdout, "OpenStderr": exec.AttachStderr,
		"CanRemove": !exec.Running, "ContainerID": exec.ContainerID, "DetachKeys": "",
		"Pid": 0,
	})
	return nil
}

func (e *Engine) startExec(w http.ResponseWriter, r *http.Request) error {
	record, exec, err := e.findExec(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	_, c, err := e.findContainer(r.Context(), exec.ContainerID)
	if err != nil {
		return err
	}
	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	if e.stateFor(r.Context(), c, pod).Paused {
		return pausedExecConflict(c)
	}
	var request struct {
		Detach bool `json:"Detach"`
		Tty    bool `json:"Tty"`
	}
	if r.Body != nil {
		_ = decode(w, r, &request)
	}
	execRequest := ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
		Command: exec.Cmd, Env: exec.Env, WorkingDir: exec.WorkingDir, Tty: exec.Tty,
	}
	exec.Running = true
	if err := e.updateRecord(r.Context(), record, exec); err != nil {
		return err
	}
	e.emitContainer(execAction("exec_start", exec.Cmd), c, map[string]string{"execID": exec.ID})
	if request.Detach {
		go func() {
			code, runErr := e.runtime.Exec(context.Background(), execRequest)
			e.finishExec(exec, code, runErr)
		}()
		w.WriteHeader(http.StatusOK)
		return nil
	}
	connection, buffered, err := hijackConnection(w)
	if err != nil {
		return err
	}
	defer connection.Close()
	if err := writeUpgrade(buffered, exec.Tty); err != nil {
		return nil
	}
	streamCtx, streamCancel := e.streamingContext(r.Context())
	defer streamCancel()
	output := newStreamPair(cancelOnErrorWriter{writer: connection, cancel: streamCancel}, exec.Tty)
	if exec.AttachStdin {
		execRequest.Stdin = hijackedInput(connection, buffered)
	}
	if exec.AttachStdout {
		execRequest.Stdout = output.stdout
	}
	if exec.AttachStderr {
		execRequest.Stderr = output.stderr
	}
	if exec.Tty {
		queue := newResizeQueue()
		key := execResizeKey(exec.ID)
		e.registerResize(key, queue)
		defer e.unregisterResize(key, queue)
		execRequest.Resize = queue.channel()
	}
	code, runErr := e.runtime.Exec(streamCtx, execRequest)
	e.finishExec(exec, code, runErr)
	return nil
}

func (e *Engine) finishExec(exec ExecRecord, code int, runErr error) {
	exec.Running = false
	if code < 0 {
		code = -1
	}
	if runErr != nil && code < 0 {
		e.logf("exec %s failed: %v", exec.ID, runErr)
	}
	exec.ExitCode = &code
	record, err := e.getRecord(context.Background(), "exec", exec.ID)
	if err != nil {
		return
	}
	if err := e.updateRecord(context.Background(), record, exec); err != nil {
		e.logf("update exec %s: %v", exec.ID, err)
	}
	e.emitContainer("exec_die", ContainerRecord{
		ID:     exec.ContainerID,
		Name:   exec.ContainerName,
		Config: ContainerConfig{Image: exec.Image, Labels: exec.Labels},
	}, map[string]string{"execID": exec.ID, "exitCode": strconv.Itoa(code)})
}

// execAction renders the Docker action string for exec lifecycle events,
// which embed the command after the action name (for example
// "exec_create: sh -c true") so that the CLI's fuzzy event filter matches.
func execAction(prefix string, cmd []string) string {
	return prefix + ": " + strings.Join(cmd, " ")
}

func (e *Engine) removeExecRecords(ctx context.Context, containerID string) error {
	records, err := e.records(ctx, "exec")
	if err != nil {
		return err
	}
	for i := range records {
		var exec ExecRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &exec); err != nil {
			continue
		}
		if exec.ContainerID == containerID {
			if err := e.removeRecord(ctx, &records[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) buildRoutes() {
	e.handle("POST /grpc", false, func(w http.ResponseWriter, r *http.Request) error {
		if !e.buildKitTransportEnabled() {
			return fail(501, buildKitTransportDisabledMessage)
		}
		return e.buildkit.ServeGRPC(w, r)
	})
	e.handle("POST /session", false, func(w http.ResponseWriter, r *http.Request) error {
		if !e.buildKitTransportEnabled() {
			return fail(501, buildKitTransportDisabledMessage)
		}
		return e.buildkit.ServeSession(w, r)
	})
	e.handle("POST /build", true, func(w http.ResponseWriter, r *http.Request) error {
		return fail(501, "the legacy Docker /build endpoint is not supported. dink proxies Buildx/BuildKit at /grpc when a BuildKit endpoint is configured")
	})
	e.handle("POST /build/prune", true, func(w http.ResponseWriter, r *http.Request) error {
		jsonResponse(w, 200, object{"CachesDeleted": []string{}, "SpaceReclaimed": 0})
		return nil
	})
}

const buildKitTransportDisabledMessage = "BuildKit transport is disabled: dink requires --buildkit-image (an opt-in managed rootless builder) and a registry handoff (--buildkit-push/--buildkit-runtime, or the --registry-push/--registry-runtime defaults). dink never falls back to a privileged buildx container"

// buildKitTransportEnabled applies the explicit BuildKit transport gate. Both
// the opt-in managed rootless builder and a fully configured registry handoff
// must be present. An external --buildkit-endpoint alone (or with a handoff) is
// intentionally not eligible because dink cannot verify that backend's
// ownership or readiness.
func (e *Engine) buildKitTransportEnabled() bool {
	return e != nil && e.buildkit != nil && e.cfg.BuildKitImage != "" && e.managedBuildKit != nil &&
		e.buildPushRepository != "" && e.buildRuntimeRepository != ""
}

func (e *Engine) systemRoutes() {
	e.handle("GET /events", false, e.eventsHandler)
	e.handle("GET /system/df", false, func(w http.ResponseWriter, r *http.Request) error {
		return e.systemDF(w, r)
	})
	e.handle("POST /containers/prune", true, e.pruneContainers)
	e.handle("GET /containers/{id}/stats", false, e.containerStats)
	e.handle("POST /containers/{id}/pause", true, e.containerPause)
	e.handle("POST /containers/{id}/unpause", true, e.containerUnpause)
	e.handle("POST /containers/{id}/update", true, func(w http.ResponseWriter, r *http.Request) error {
		return fail(501, "updating container resources in place is not supported by dink")
	})
	e.handle("GET /containers/{id}/top", false, e.containerTop)
}

func (e *Engine) pruneContainers(w http.ResponseWriter, r *http.Request) error {
	records, err := e.records(r.Context(), "container")
	if err != nil {
		return err
	}
	deleted := []string{}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		pod, err := e.podFor(r.Context(), c)
		if err != nil {
			return err
		}
		if c.PodGroupOwnerID != "" {
			// A member is not the owner of the Pod. Remove only its record;
			// the Pod and every other member must survive.
			if pod != nil && e.stateFor(r.Context(), c, pod).Running {
				continue
			}
			if err := e.removeExecRecords(r.Context(), c.ID); err != nil {
				return err
			}
			if err := e.cleanupMountSecrets(r.Context(), c); err != nil {
				return err
			}
			if err := e.removeRecord(r.Context(), &records[i]); err != nil {
				return err
			}
			deleted = append(deleted, c.ID)
			e.emitContainer("destroy", c, nil)
			continue
		}
		if pod != nil && e.stateFor(r.Context(), c, pod).Running {
			continue
		}
		if pod != nil {
			grace := int64(0)
			if err := e.deletePod(r.Context(), pod, &grace); err != nil {
				return err
			}
			e.markGroupJoinersStopped(r.Context(), c.ID, 137)
		}
		if err := e.syncDNSAfterRemoval(r.Context(), c); err != nil {
			e.logf("sync DNS after prune %s: %v", c.Name, err)
		}
		if err := e.removeExecRecords(r.Context(), c.ID); err != nil {
			return err
		}
		if err := e.cleanupMountSecrets(r.Context(), c); err != nil {
			return err
		}
		if err := e.removeRecord(r.Context(), &records[i]); err != nil {
			return err
		}
		deleted = append(deleted, c.ID)
		e.emitContainer("destroy", c, nil)
	}
	jsonResponse(w, 200, object{"ContainersDeleted": deleted, "SpaceReclaimed": 0})
	return nil
}
