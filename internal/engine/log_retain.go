package engine

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	core "k8s.io/api/core/v1"
)

const (
	// retainedLogReadLimit bounds how much of the Kubernetes log stream is
	// read before the Pod is deleted. retainedLogKeepLimit is the smaller
	// tail persisted in the container record (a ConfigMap, so it must stay
	// well under the ConfigMap size limit).
	retainedLogReadLimit = 4 << 20
	retainedLogKeepLimit = 256 << 10
	retainedLogTailLines = 2000
	retainedLogTimeout   = 5 * time.Second
)

// captureRetainedLogTail reads a bounded, timestamped tail of a container's
// Kubernetes log before the backing Pod is deleted. The result is best-effort:
// ok=false means no tail was captured and any previously stored tail must be
// discarded so a stale generation is never served.
func (e *Engine) captureRetainedLogTail(ctx context.Context, pod *core.Pod, c ContainerRecord) (data []byte, truncated bool, ok bool) {
	if pod == nil || pod.UID == "" {
		return nil, false, false
	}
	// The stop request may be cancelled by the client; capture with an
	// independent deadline so a disconnect does not silently lose logs.
	captureCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), retainedLogTimeout)
	defer cancel()
	stream, err := e.runtime.Logs(captureCtx, pod.Name, pod.UID, c.kubeContainer(), LogOptions{
		Timestamps: true,
		Tail:       retainedLogTailLines,
	})
	if err != nil {
		return nil, false, false
	}
	defer stream.Close()
	payload, err := io.ReadAll(io.LimitReader(stream, retainedLogReadLimit))
	if err != nil && len(payload) == 0 {
		return nil, false, false
	}
	if len(payload) > retainedLogKeepLimit {
		if !bytes.HasSuffix(payload, []byte("\n")) {
			if i := bytes.LastIndexByte(payload, '\n'); i >= 0 {
				payload = payload[:i+1]
			}
		}
		payload = payload[len(payload)-retainedLogKeepLimit:]
		if i := bytes.IndexByte(payload, '\n'); i >= 0 {
			payload = payload[i+1:]
		}
		truncated = true
	}
	return payload, truncated, true
}

// parseStoredLogOptions mirrors the live log query parsing so a retained tail
// honors the same --tail/--since/--until/--timestamps options.
func parseStoredLogOptions(r *http.Request) (LogOptions, error) {
	options := LogOptions{Follow: queryTrue(r, "follow"), Timestamps: queryTrue(r, "timestamps"), Tail: -1}
	if tail := r.URL.Query().Get("tail"); tail != "" && tail != "all" {
		parsed, err := strconv.ParseInt(tail, 10, 64)
		if err != nil || parsed < 0 {
			return options, fail(400, "invalid tail value")
		}
		options.Tail = parsed
	}
	for _, key := range []string{"since", "until"} {
		if value := r.URL.Query().Get(key); value != "" {
			parsed, err := parseDockerTime(value)
			if err != nil {
				return options, fail(400, "invalid %s timestamp", key)
			}
			if key == "since" {
				options.Since = parsed
			} else {
				options.Until = parsed
			}
		}
	}
	return options, nil
}

// filterRetainedLogs applies Docker's log selection options to a stored
// timestamped tail. Timestamps are only emitted when requested; lines without
// a parseable timestamp are treated as continuations and kept.
func filterRetainedLogs(data []byte, options LogOptions) []byte {
	if len(data) == 0 {
		return nil
	}
	lines := bytes.SplitAfter(data, []byte("\n"))
	kept := make([][]byte, 0, len(lines))
	for _, line := range lines {
		if len(line) == 0 {
			continue
		}
		body := line
		hasNewline := body[len(body)-1] == '\n'
		if hasNewline {
			body = body[:len(body)-1]
		}
		body = bytes.TrimSuffix(body, []byte("\r"))
		stamp, rest, ok := splitLogTimestamp(body)
		if ok {
			if !options.Since.IsZero() && stamp.Before(options.Since) {
				continue
			}
			if !options.Until.IsZero() && stamp.After(options.Until) {
				continue
			}
			if !options.Timestamps {
				body = rest
			}
		}
		if hasNewline {
			body = append(append([]byte{}, body...), '\n')
		}
		kept = append(kept, append([]byte{}, body...))
	}
	if options.Tail >= 0 && int64(len(kept)) > options.Tail {
		kept = kept[int64(len(kept))-options.Tail:]
	}
	return bytes.Join(kept, nil)
}

// filterLogLine applies Docker's --since/--until selection to one line of a
// timestamped Kubernetes log stream. stop reports that the line is past
// --until, so no later line can qualify either.
func filterLogLine(line []byte, options LogOptions) (payload []byte, emit, stop bool) {
	stamp, rest, ok := splitLogTimestamp(line)
	if !ok {
		return line, len(line) > 0, false
	}
	if !options.Since.IsZero() && stamp.Before(options.Since) {
		return nil, false, false
	}
	if !options.Until.IsZero() && stamp.After(options.Until) {
		return nil, false, true
	}
	if options.Timestamps {
		return line, true, false
	}
	return rest, len(rest) > 0, false
}

// writeFilteredLogs copies a timestamped log stream to the Docker response,
// dropping lines outside --since/--until and hiding the timestamps when the
// client did not request them.
func writeFilteredLogs(stream io.Reader, out streamPair, options LogOptions) error {
	reader := bufio.NewReaderSize(stream, 32*1024)
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			payload, emit, stop := filterLogLine(line, options)
			if emit && len(payload) > 0 {
				if _, err := out.stdout.Write(payload); err != nil {
					return nil
				}
			}
			if stop {
				return nil
			}
		}
		if readErr != nil {
			return nil
		}
	}
}

func splitLogTimestamp(line []byte) (time.Time, []byte, bool) {
	index := bytes.IndexByte(line, ' ')
	if index <= 0 {
		return time.Time{}, nil, false
	}
	stamp, err := time.Parse(time.RFC3339Nano, string(line[:index]))
	if err != nil {
		return time.Time{}, nil, false
	}
	return stamp, line[index+1:], true
}

// serveRetainedLogs emits a stored tail for a container whose backing Pod has
// already been deleted. This is the only fallback: it never fabricates output
// for a container that never produced or captured any.
func (e *Engine) serveRetainedLogs(w http.ResponseWriter, r *http.Request, c ContainerRecord) error {
	options, err := parseStoredLogOptions(r)
	if err != nil {
		return err
	}
	tty := containerIsTTY(c)
	contentType := rawStream
	if !tty {
		contentType = multiplexedStream
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(http.StatusOK)
	body := filterRetainedLogs(c.LogTail, options)
	if len(body) == 0 {
		return nil
	}
	output := newStreamPair(w, tty)
	_, _ = output.stdout.Write(body)
	return nil
}

// retainedTailAvailable reports whether the record holds a captured tail that
// can be served after the backing Pod was deleted.
func retainedTailAvailable(c ContainerRecord) bool {
	return c.Stopped != nil && c.LogCaptured
}
