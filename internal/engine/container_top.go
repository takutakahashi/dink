package engine

import (
	"net/http"
	"strings"
)

const maxContainerTopOutputBytes = 1 << 20

func (e *Engine) containerTop(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	command, err := containerTopCommand(r.URL.Query().Get("ps_args"))
	if err != nil {
		return err
	}
	stdout := &cappedBuffer{limit: maxContainerTopOutputBytes}
	stderr := &cappedBuffer{limit: maxArchiveStderrBytes}
	code, runErr := e.runtime.Exec(r.Context(), ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
		Command: command, Stdout: stdout, Stderr: stderr,
	})
	if runErr != nil {
		return runErr
	}
	if stdout.Truncated() {
		return fail(413, "container top output exceeds the %d byte safety limit", maxContainerTopOutputBytes)
	}
	if code != 0 {
		message := strings.TrimSpace(stderr.String())
		if code == 127 || strings.Contains(strings.ToLower(message), "not found") {
			return fail(400, "container top requires a ps executable in the container image PATH")
		}
		if message == "" {
			return fail(500, "container ps command failed with exit code %d", code)
		}
		if len(message) > 2000 {
			message = message[:2000] + "..."
		}
		return fail(500, "container ps command failed: %s", message)
	}
	titles, processes, err := parseContainerTop(stdout.String())
	if err != nil {
		return err
	}
	jsonResponse(w, http.StatusOK, object{"Titles": titles, "Processes": processes})
	return nil
}

func containerTopCommand(raw string) ([]string, error) {
	if strings.ContainsAny(raw, "\x00\r\n") {
		return nil, fail(400, "ps_args must not contain NUL or newline characters")
	}
	command := []string{"ps"}
	if strings.TrimSpace(raw) == "" {
		return append(command, "-ef"), nil
	}
	arguments := strings.Fields(raw)
	if len(arguments) > 32 {
		return nil, fail(400, "ps_args contains too many arguments")
	}
	return append(command, arguments...), nil
}

func parseContainerTop(output string) ([]string, [][]string, error) {
	lines := strings.Split(strings.ReplaceAll(output, "\r\n", "\n"), "\n")
	nonempty := lines[:0]
	for _, line := range lines {
		if strings.TrimSpace(line) != "" {
			nonempty = append(nonempty, line)
		}
	}
	if len(nonempty) == 0 {
		return nil, nil, fail(500, "container ps command returned no output")
	}
	titles := strings.Fields(nonempty[0])
	if len(titles) == 0 {
		return nil, nil, fail(500, "container ps command returned no column titles")
	}
	processes := make([][]string, 0, len(nonempty)-1)
	for _, line := range nonempty[1:] {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		row := make([]string, len(titles))
		for i := 0; i < len(titles); i++ {
			switch {
			case i < len(titles)-1 && i < len(fields):
				row[i] = fields[i]
			case i == len(titles)-1 && i < len(fields):
				// ps prints the command and its arguments as the final
				// whitespace-separated columns. Docker top exposes that as one
				// cell so every row has exactly one value per title.
				row[i] = strings.Join(fields[i:], " ")
			}
		}
		if isContainerTopProbe(row[len(row)-1]) {
			continue
		}
		processes = append(processes, row)
	}
	return titles, processes, nil
}

func isContainerTopProbe(command string) bool {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return false
	}
	name := fields[0]
	if index := strings.LastIndexByte(name, '/'); index >= 0 {
		name = name[index+1:]
	}
	return name == "ps"
}
