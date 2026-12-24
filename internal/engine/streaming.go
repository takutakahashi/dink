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
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	streamStdin  = byte(0)
	streamStdout = byte(1)
	streamStderr = byte(2)

	multiplexedStream = "application/vnd.docker.multiplexed-stream"
	rawStream         = "application/vnd.docker.raw-stream"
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
	for subscriber := range e.events {
		select {
		case subscriber <- event:
		default:
			// Slow event consumers drop events rather than blocking the engine.
		}
	}
}

func (e *Engine) subscribeEvents() chan Event {
	subscriber := make(chan Event, 128)
	e.eventMu.Lock()
	e.events[subscriber] = struct{}{}
	e.eventMu.Unlock()
	return subscriber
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
	until := time.Time{}
	if value := r.URL.Query().Get("until"); value != "" {
		until, err = parseDockerTime(value)
		if err != nil {
			return fail(400, "invalid until timestamp")
		}
	}
	subscriber := e.subscribeEvents()
	defer e.unsubscribeEvents(subscriber)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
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
			if err := json.NewEncoder(w).Encode(event); err != nil {
				return nil
			}
			_ = controller.Flush()
		}
	}
}

func matchEvent(event Event, filters filterSet) bool {
	if len(filters) == 0 {
		return true
	}
	if !matchesAny(filters["type"], func(value string) bool { return value == event.Type }) {
		return false
	}
	if !matchesAny(filters["event"], func(value string) bool { return value == event.Action }) {
		return false
	}
	if !matchesAny(filters["container"], func(value string) bool {
		return strings.HasPrefix(event.Actor.ID, value) || strings.Contains(event.Actor.Attributes["name"], value)
	}) {
		return false
	}
	if !matchesAny(filters["image"], func(value string) bool {
		return strings.Contains(event.Actor.Attributes["image"], value)
	}) {
		return false
	}
	return true
}

func parseDockerTime(value string) (time.Time, error) {
	if parsed, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return parsed, nil
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(seconds, 0), nil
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
	stream, err := e.runtime.Logs(r.Context(), pod.Name, pod.UID, c.kubeContainer(), options)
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

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	pod, err := e.waitForAttach(ctx, c.ID)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			e.logf("attach %s: %v", c.Name, err)
		}
		return nil
	}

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
			go e.attachStdin(streamCtx, pod, c.kubeContainer(), input, tty, resizeChannel)
		}
		if stdout || stderr {
			// Kubernetes log streams do not carry per-stream headers, so
			// combined output is emitted on the stdout stream. This is a
			// documented limitation of the Kubernetes backend.
			if err := e.copyAttachLogs(ctx, pod, c.kubeContainer(), output.stdout); err != nil && !errors.Is(err, context.Canceled) {
				e.logf("attach logs %s: %v", c.Name, err)
			}
		}
		return nil
	}

	if !stdin {
		input = nil
	}
	err = e.runtime.Attach(streamCtx, AttachRequest{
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

// waitForAttach waits for the owned Pod created by a concurrent start. Attach
// itself is read-only and must never take the engine mutation lock.
func (e *Engine) waitForAttach(ctx context.Context, id string) (*core.Pod, error) {
	_, c, err := e.findContainer(ctx, id)
	if err != nil {
		return nil, err
	}
	timeout := time.NewTimer(5 * time.Minute)
	defer timeout.Stop()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		pod, err := e.podFor(ctx, c)
		if err != nil {
			return nil, err
		}
		if pod != nil && pod.UID != "" {
			status := podContainerStatus(pod, c.kubeContainer())
			if status != nil && (status.State.Running != nil || status.State.Terminated != nil) {
				return pod, nil
			}
			if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
				return pod, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout.C:
			return nil, fail(504, "timed out waiting for container to attach")
		case <-ticker.C:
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
	if _, err := e.runningPod(r.Context(), c); err != nil {
		return err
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
	}
	if _, err := e.store(r.Context(), "exec", exec.ID, exec); err != nil {
		return err
	}
	e.emit("exec", "create", exec.ID, map[string]string{"execID": exec.ID, "container": c.ID})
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
	e.handle("GET /containers/{id}/stats", false, func(w http.ResponseWriter, r *http.Request) error {
		return fail(501, "streaming container statistics are not implemented by dink")
	})
	e.handle("POST /containers/{id}/pause", true, func(w http.ResponseWriter, r *http.Request) error {
		return fail(501, "pausing containers is not supported by the Kubernetes runtime")
	})
	e.handle("POST /containers/{id}/unpause", true, func(w http.ResponseWriter, r *http.Request) error {
		return fail(501, "pausing containers is not supported by the Kubernetes runtime")
	})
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
			e.emit("container", "destroy", c.ID, map[string]string{"name": c.Name})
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
		e.emit("container", "destroy", c.ID, map[string]string{"name": c.Name})
	}
	jsonResponse(w, 200, object{"ContainersDeleted": deleted, "SpaceReclaimed": 0})
	return nil
}
