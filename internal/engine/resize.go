package engine

import (
	"net/http"
	"strconv"
	"sync"
)

// resizeQueue buffers terminal size changes for one attach or exec session.
// Docker clients send POST /containers/{id}/resize or /exec/{id}/resize as the
// terminal window changes; the queue feeds those sizes to the Kubernetes
// remotecommand stream.
type resizeQueue struct {
	mu     sync.Mutex
	sizes  chan TerminalSize
	closed bool
}

func newResizeQueue() *resizeQueue {
	return &resizeQueue{sizes: make(chan TerminalSize, 8)}
}

func (q *resizeQueue) push(width, height uint16) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	select {
	case q.sizes <- TerminalSize{Width: width, Height: height}:
	default:
		// Keep the newest size rather than blocking a resize request when a
		// client resizes faster than the stream consumes notifications.
		select {
		case <-q.sizes:
		default:
		}
		select {
		case q.sizes <- TerminalSize{Width: width, Height: height}:
		default:
		}
	}
}

func (q *resizeQueue) close() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.sizes)
	}
	q.mu.Unlock()
}

func (q *resizeQueue) channel() <-chan TerminalSize { return q.sizes }

func execResizeKey(id string) string      { return "exec:" + id }
func containerResizeKey(id string) string { return "container:" + id }

func (e *Engine) registerResize(key string, queue *resizeQueue) {
	e.resizeMu.Lock()
	if e.resizes == nil {
		e.resizes = map[string]*resizeQueue{}
	}
	previous := e.resizes[key]
	e.resizes[key] = queue
	e.resizeMu.Unlock()
	if previous != nil && previous != queue {
		previous.close()
	}
}

func (e *Engine) unregisterResize(key string, queue *resizeQueue) {
	e.resizeMu.Lock()
	if e.resizes[key] == queue {
		delete(e.resizes, key)
	}
	e.resizeMu.Unlock()
	queue.close()
}

func (e *Engine) pushResize(key string, width, height uint16) bool {
	e.resizeMu.Lock()
	queue := e.resizes[key]
	e.resizeMu.Unlock()
	if queue == nil {
		return false
	}
	queue.push(width, height)
	return true
}

func parseResizeSize(r *http.Request) (uint16, uint16, error) {
	parse := func(name string) (uint16, error) {
		raw := r.URL.Query().Get(name)
		if raw == "" {
			return 0, fail(400, "missing %s resize parameter", name)
		}
		value, err := strconv.ParseUint(raw, 10, 16)
		if err != nil {
			return 0, fail(400, "invalid %s resize parameter", name)
		}
		return uint16(value), nil
	}
	height, err := parse("h")
	if err != nil {
		return 0, 0, err
	}
	width, err := parse("w")
	if err != nil {
		return 0, 0, err
	}
	return width, height, nil
}

// containerResize changes the TTY size of the container's process. Kubernetes
// exposes this through the attach stream's terminal-size queue, so a resize is
// applied to the active attach session; without an active session it is a
// no-op that still reports success (Docker clients ignore transient resize
// errors during attach startup).
func (e *Engine) containerResize(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	width, height, err := parseResizeSize(r)
	if err != nil {
		return err
	}
	pod, err := e.podFor(r.Context(), c)
	if err != nil {
		return err
	}
	if pod == nil || !e.stateFor(r.Context(), c, pod).Running {
		return fail(409, "container %s is not running", c.Name)
	}
	e.pushResize(containerResizeKey(c.ID), width, height)
	w.WriteHeader(http.StatusOK)
	return nil
}

// execResize changes the TTY size of an exec session.
func (e *Engine) execResize(w http.ResponseWriter, r *http.Request) error {
	_, exec, err := e.findExec(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	width, height, err := parseResizeSize(r)
	if err != nil {
		return err
	}
	if !exec.Tty {
		return fail(400, "exec instance %s does not have a TTY", exec.ID)
	}
	if !exec.Running {
		return fail(400, "exec process is not started")
	}
	e.pushResize(execResizeKey(exec.ID), width, height)
	w.WriteHeader(http.StatusOK)
	return nil
}
