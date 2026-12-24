package engine

import (
	"net/http"
	"strconv"
	"strings"
)

// linuxSignals maps the signal names Docker accepts to Linux signal numbers.
// The kill endpoint translates them to `kill -<number> 1`, which targets the
// container's init process exactly as Docker's kill request does.
var linuxSignals = map[string]int{
	"HUP": 1, "INT": 2, "QUIT": 3, "ILL": 4, "TRAP": 5, "ABRT": 6,
	"BUS": 7, "FPE": 8, "KILL": 9, "USR1": 10, "SEGV": 11, "USR2": 12,
	"PIPE": 13, "ALRM": 14, "TERM": 15, "STKFLT": 16, "CHLD": 17,
	"CONT": 18, "STOP": 19, "TSTP": 20, "TTIN": 21, "TTOU": 22,
	"URG": 23, "XCPU": 24, "XFSZ": 25, "VTALRM": 26, "PROF": 27,
	"WINCH": 28, "IO": 29, "PWR": 30, "SYS": 31,
}

// parseKillSignal resolves the Docker `signal` query value. An empty value
// means SIGKILL. The bool reports whether the resolved signal is SIGKILL,
// which the existing synchronous stop path handles.
func parseKillSignal(raw string) (int, bool, error) {
	value := strings.ToUpper(strings.TrimSpace(raw))
	if value == "" {
		return sigKILL, true, nil
	}
	if number, err := strconv.Atoi(value); err == nil {
		if number < 0 || number > 64 {
			return 0, false, fail(400, "invalid signal: %q", raw)
		}
		return number, number == sigKILL, nil
	}
	name := strings.TrimPrefix(value, "SIG")
	number, ok := linuxSignals[name]
	if !ok {
		return 0, false, fail(400, "invalid signal: %q", raw)
	}
	return number, number == sigKILL, nil
}

const sigKILL = 9

func (e *Engine) killContainer(w http.ResponseWriter, r *http.Request) error {
	signal, kill, err := parseKillSignal(r.URL.Query().Get("signal"))
	if err != nil {
		return err
	}
	record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	if kill {
		zero := int64(0)
		if err := e.stop(r.Context(), record, c, &zero); err != nil {
			if statusOf(err) == http.StatusNotModified {
				return fail(409, "container %s is not running", c.Name)
			}
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}

	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	stderr := &cappedBuffer{limit: maxArchiveStderrBytes}
	code, runErr := e.runtime.Exec(r.Context(), ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
		Command: []string{"kill", "-" + strconv.Itoa(signal), "1"}, Stderr: stderr,
	})
	if runErr != nil {
		return runErr
	}
	if code != 0 {
		message := strings.TrimSpace(stderr.String())
		if code == 126 || code == 127 || strings.Contains(strings.ToLower(message), "not found") {
			return fail(501, "container kill requires a kill executable in the container image PATH")
		}
		if len(message) > 2000 {
			message = message[:2000] + "..."
		}
		if message == "" {
			return fail(500, "container kill command failed with exit code %d", code)
		}
		return fail(500, "container kill command failed: %s", message)
	}
	e.emit("container", "kill", c.ID, map[string]string{"name": c.Name, "signal": strconv.Itoa(signal)})
	w.WriteHeader(http.StatusNoContent)
	return nil
}
