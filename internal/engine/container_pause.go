package engine

import (
	"context"
	"net/http"
	"strings"

	core "k8s.io/api/core/v1"
)

const maxPauseStderrBytes = 4096

// pauseSignalCommand stops or resumes every process visible inside the
// workload container. Docker freezes the whole cgroup atomically; dink runs
// unprivileged and has no cgroup freezer, so it signals the processes that
// exist at request time. A process created concurrently with the request or by
// a kubelet exec probe is outside that snapshot; docs record this difference.
func pauseSignalCommand(signal string) []string {
	return []string{"sh", "-c",
		`self=$$; for d in /proc/[0-9]*; do pid=${d#/proc/}; [ "$pid" = "$self" ] && continue; kill -` +
			signal + ` "$pid" 2>/dev/null || true; done`}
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
		Command: pauseSignalCommand(signal), Stderr: stderr,
	})
	if err != nil {
		return err
	}
	if code != 0 {
		message := strings.TrimSpace(stderr.String())
		if code == 127 || strings.Contains(strings.ToLower(message), "not found") {
			return fail(400, "pausing containers requires sh and kill in the container image PATH")
		}
		if message == "" {
			return fail(500, "%s signal command failed with exit code %d", action, code)
		}
		if len(message) > 2000 {
			message = message[:2000] + "..."
		}
		return fail(500, "%s signal command failed: %s", action, message)
	}
	c.Paused = pause
	if err := e.updateRecord(ctx, record, *c); err != nil {
		// The processes were already signalled. Undo that so the record cannot
		// disagree with the live process state after a failed write.
		undo := "STOP"
		if pause {
			undo = "CONT"
		}
		_, _ = e.runtime.Exec(ctx, ExecRequest{
			Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
			Command: pauseSignalCommand(undo),
		})
		return err
	}
	e.emit("container", action, c.ID, map[string]string{"name": c.Name})
	return nil
}
