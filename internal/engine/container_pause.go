package engine

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	core "k8s.io/api/core/v1"
)

const maxPauseStderrBytes = 4096

// pauseSignalCommand stops or resumes every process visible inside the
// workload container. Docker freezes the whole cgroup atomically; dink runs
// unprivileged and has no cgroup freezer, so it signals the processes that
// exist at request time and then verifies the requested state. A process
// created concurrently with the request or by a kubelet exec probe is outside
// that snapshot; docs record this difference.
func pauseSignalCommand(signal string, paused bool) []string {
	// SIGSTOP sent by a process inside the same PID namespace is ignored for
	// the namespace init (kernel sig_task_ignored only forces kernel-generated
	// signals). Report that case separately: it is not a transient failure and
	// requires a cgroup freezer or a workload supervisor rather than retries.
	expected := `case "$state" in T|t|Z) ;; *) if [ "$pid" = 1 ]; then init_active=1; else kill -` + signal + ` "$pid" 2>/dev/null; pending=1; fi ;; esac`
	if !paused {
		expected = `case "$state" in T|t) kill -` + signal + ` "$pid" 2>/dev/null; pending=1 ;; esac`
	}
	script := `self=$$; failed=0
for d in /proc/[0-9]*; do
  pid=${d#/proc/}
  [ "$pid" = "$self" ] && continue
  if ! kill -` + signal + ` "$pid" 2>/dev/null; then
    [ -d "$d" ] && { echo "cannot signal process $pid" >&2; failed=1; }
  fi
done
[ "$failed" -eq 0 ] || exit 1
n=0
while [ "$n" -lt 30 ]; do
  pending=0
  init_active=0
  for d in /proc/[0-9]*; do
    pid=${d#/proc/}
    [ "$pid" = "$self" ] && continue
    line=
    read -r line < "$d/stat" 2>/dev/null || continue
    rest=${line##*) }
    state=${rest%% *}
    rest=${rest#* }
    ppid=${rest%% *}
    [ "$ppid" = "$self" ] && continue
    ` + expected + `
  done
  if [ "$pending" -eq 0 ]; then
    [ "$init_active" -eq 0 ] && exit 0
    echo "pid 1 (container init) is still active after SIGSTOP" >&2
    exit 2
  fi
  n=$((n+1))
  sleep 0.1 2>/dev/null || sleep 1
done
echo "processes did not reach the requested signal state" >&2
exit 1`
	return []string{"sh", "-c", script}
}

// pausedExecConflict matches Docker's rejection when exec targets a container
// whose processes are frozen. exec create and start both reject so an instance
// created before a pause cannot be started while the freeze is active.
func pausedExecConflict(c ContainerRecord) error {
	return fail(409, "Container %s is paused, unpause the container before exec", c.ID)
}

func (e *Engine) containerPause(w http.ResponseWriter, r *http.Request) error {
	return e.setContainerPaused(w, r, true)
}

func (e *Engine) containerUnpause(w http.ResponseWriter, r *http.Request) error {
	return e.setContainerPaused(w, r, false)
}

func (e *Engine) setContainerPaused(w http.ResponseWriter, r *http.Request, pause bool) error {
	record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	if err := e.setPaused(r.Context(), record, &c, pause); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (e *Engine) setPaused(ctx context.Context, record *core.ConfigMap, c *ContainerRecord, pause bool) error {
	if c.PodGroupOwnerID != "" {
		return fail(501, "pausing a shared-network member is not supported because its gate process reports member exit")
	}
	pod, err := e.podFor(ctx, *c)
	if err != nil {
		return err
	}
	if pod == nil || !e.stateFor(ctx, *c, pod).Running {
		return fail(409, "Container %s is not running", c.ID)
	}
	if c.Paused == pause {
		if pause {
			return fail(409, "Container %s is already paused", c.ID)
		}
		return fail(409, "Container %s is not paused", c.ID)
	}
	signal, action := "STOP", "pause"
	if !pause {
		signal, action = "CONT", "unpause"
	}
	stderr := &cappedBuffer{limit: maxPauseStderrBytes}
	code, err := e.runtime.Exec(ctx, ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
		Command: pauseSignalCommand(signal, pause), Stderr: stderr,
	})
	if err != nil {
		return err
	}
	if code != 0 {
		message := strings.TrimSpace(stderr.String())
		missingTools := code == 127 || strings.Contains(strings.ToLower(message), "not found")
		if pause && !missingTools {
			// A failed pause may have left every process except the
			// unsignalable namespace init stopped. Resume them so the
			// container is never left half-frozen.
			rollbackStderr := &cappedBuffer{limit: maxPauseStderrBytes}
			rollbackCode, rollbackErr := e.runtime.Exec(ctx, ExecRequest{
				Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
				Command: pauseSignalCommand("CONT", false), Stderr: rollbackStderr,
			})
			if rollbackErr != nil {
				return fail(500, "pause signal command failed (%s) and resuming the signalled processes failed: %v; the container may be partially stopped", signalFailure(message, code), rollbackErr)
			}
			if rollbackCode != 0 {
				return fail(500, "pause signal command failed (%s) and resuming the signalled processes failed: %s; the container may be partially stopped", signalFailure(message, code), signalFailure(strings.TrimSpace(rollbackStderr.String()), rollbackCode))
			}
		}
		if missingTools {
			return fail(400, "pausing containers requires sh and kill in the container image PATH")
		}
		if code == 2 {
			return fail(501, "cannot pause container %s: pid 1 of the container PID namespace ignores SIGSTOP from inside the namespace; Docker-compatible pause requires a cgroup freezer or a workload supervisor", c.ID)
		}
		return fail(500, "%s signal command failed: %s", action, signalFailure(message, code))
	}
	c.Paused = pause
	if err := e.updateRecord(ctx, record, *c); err != nil {
		// The processes were already signalled. Undo that so the record cannot
		// disagree with the live process state after a failed write.
		undo := "STOP"
		if pause {
			undo = "CONT"
		}
		undoStderr := &cappedBuffer{limit: maxPauseStderrBytes}
		undoCode, undoErr := e.runtime.Exec(ctx, ExecRequest{
			Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
			Command: pauseSignalCommand(undo, !pause), Stderr: undoStderr,
		})
		if undoErr != nil {
			return fail(500, "container %s was signalled but the record update failed (%v) and the undo failed: %v; the container may be partially stopped", c.ID, err, undoErr)
		}
		if undoCode != 0 {
			return fail(500, "container %s was signalled but the record update failed (%v) and the undo failed: %s; the container may be partially stopped", c.ID, err, signalFailure(strings.TrimSpace(undoStderr.String()), undoCode))
		}
		return err
	}
	e.emit("container", action, c.ID, map[string]string{"name": c.Name})
	return nil
}

// signalFailure renders the bounded command output for an error response,
// falling back to the exit code when the command printed nothing useful.
func signalFailure(message string, code int) string {
	if message == "" {
		return fmt.Sprintf("exit code %d", code)
	}
	if len(message) > 2000 {
		message = message[:2000] + "..."
	}
	return message
}
