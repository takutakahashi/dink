package engine

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/bzip2"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ulikunitz/xz"
	core "k8s.io/api/core/v1"
)

const (
	archiveStatHeader       = "X-Docker-Container-Path-Stat"
	defaultArchiveMaxBytes  = int64(1 << 30)
	maxArchiveMetadataBytes = int64(2 << 20)
	maxArchiveEntries       = 100000
	maxArchiveStderrBytes   = 16 << 10
	archiveConflictExitCode = 3
)

type archiveMember struct {
	name      string
	directory bool
}

// archiveConflictCheckScript runs inside the owned workload container. It only
// uses shell built-ins so images without stat/find can still enforce the
// flag; images without /bin/sh fail explicitly instead of ignoring it.
const archiveConflictCheckScript = `dest=$1
shift
while [ "$#" -ge 2 ]; do
	kind=$1
	rel=$2
	shift 2
	if [ "$rel" = "." ]; then
		continue
	fi
	target=$dest/$rel
	if [ "$kind" = "d" ]; then
		if [ ! -d "$target" ] && { [ -e "$target" ] || [ -L "$target" ]; }; then
			printf 'cannot overwrite non-directory %s with a directory\n' "$rel" >&2
			exit 3
		fi
	elif [ -d "$target" ]; then
		printf 'cannot overwrite directory %s with a non-directory\n' "$rel" >&2
		exit 3
	fi
done`

// archiveOwnershipScript resolves Docker's Config.User syntax against the
// container's own account database. The passwd/group paths are parameters so
// the resolution logic can be tested without a container.
const archiveOwnershipScript = `user=$1
passwd_file=$2
group_file=$3
if [ -z "$user" ]; then
	printf '0:0\n'
	exit 0
fi
uid_part=${user%%:*}
case "$user" in
	*:*) has_group=1; gid_part=${user#*:} ;;
	*) has_group=0; gid_part= ;;
esac
resolved_uid=
resolved_gid=
primary_gid=
lookup_passwd_name() {
	[ -r "$passwd_file" ] || return 1
	while IFS=: read -r name password uid gid rest; do
		if [ "$name" = "$1" ]; then
			resolved_uid=$uid
			primary_gid=$gid
			return 0
		fi
	done < "$passwd_file"
	return 1
}
lookup_passwd_uid() {
	[ -r "$passwd_file" ] || return 1
	while IFS=: read -r name password uid gid rest; do
		if [ "$uid" = "$1" ]; then
			primary_gid=$gid
			return 0
		fi
	done < "$passwd_file"
	return 1
}
lookup_group_name() {
	[ -r "$group_file" ] || return 1
	while IFS=: read -r name password gid members; do
		if [ "$name" = "$1" ]; then
			resolved_gid=$gid
			return 0
		fi
	done < "$group_file"
	return 1
}
if [ -z "$uid_part" ]; then
	resolved_uid=0
else
	case "$uid_part" in
		*[!0-9]*)
			if ! lookup_passwd_name "$uid_part"; then
				printf 'container user %s was not found in %s\n' "$uid_part" "$passwd_file" >&2
				exit 3
			fi
			;;
		*) resolved_uid=$uid_part ;;
	esac
fi
if [ "$has_group" -eq 1 ]; then
	if [ -z "$gid_part" ]; then
		resolved_gid=0
	else
		case "$gid_part" in
			*[!0-9]*)
				if ! lookup_group_name "$gid_part"; then
					printf 'container group %s was not found in %s\n' "$gid_part" "$group_file" >&2
					exit 4
				fi
				;;
			*) resolved_gid=$gid_part ;;
		esac
	fi
else
	if [ -z "$uid_part" ]; then
		resolved_gid=0
	else
		case "$uid_part" in
			*[!0-9]*) : ;;
			*) if ! lookup_passwd_uid "$uid_part"; then primary_gid=0; fi ;;
		esac
		if [ -n "$primary_gid" ]; then
			resolved_gid=$primary_gid
		else
			resolved_gid=0
		fi
	fi
fi
case "$resolved_uid" in
	''|*[!0-9]*) printf 'resolved user ID is not numeric\n' >&2; exit 5 ;;
esac
case "$resolved_gid" in
	''|*[!0-9]*) printf 'resolved group ID is not numeric\n' >&2; exit 5 ;;
esac
printf '%s:%s\n' "$resolved_uid" "$resolved_gid"`

// archivePathStat is the Docker Engine PathStat payload carried in a base64
// JSON response header. os.FileMode is intentionally used here because that is
// what the Docker client decodes when it reconstructs a copied path locally.
type archivePathStat struct {
	Name       string      `json:"name"`
	Size       int64       `json:"size"`
	Mode       os.FileMode `json:"mode"`
	Mtime      time.Time   `json:"mtime"`
	LinkTarget string      `json:"linkTarget"`
}

type archiveExecResult struct {
	code   int
	err    error
	stderr string
}

type cappedBuffer struct {
	mutex     sync.Mutex
	limit     int
	data      bytes.Buffer
	truncated bool
}

var errArchiveRewriteLimit = errors.New("rewritten container archive exceeds the configured byte limit")

type archiveLimitedWriter struct {
	writer    io.Writer
	remaining int64
}

func (w *archiveLimitedWriter) Write(payload []byte) (int, error) {
	if int64(len(payload)) > w.remaining {
		return 0, errArchiveRewriteLimit
	}
	written, err := w.writer.Write(payload)
	w.remaining -= int64(written)
	return written, err
}

func (b *cappedBuffer) Write(payload []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if remaining := b.limit - b.data.Len(); remaining > 0 {
		if len(payload) > remaining {
			_, _ = b.data.Write(payload[:remaining])
			b.truncated = true
		} else {
			_, _ = b.data.Write(payload)
		}
	} else if len(payload) > 0 {
		b.truncated = true
	}
	return len(payload), nil
}

func (b *cappedBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.data.String()
}

func (b *cappedBuffer) Truncated() bool {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.truncated
}

// normalizeArchivePath applies the path validation common to all archive
// operations. Archive paths address the container filesystem only; dink never
// resolves them against the daemon or Kubernetes node filesystem.
func normalizeArchivePath(value string) (string, error) {
	if value == "" {
		return "", fail(400, "archive path is required")
	}
	if strings.ContainsRune(value, 0) {
		return "", fail(400, "archive path contains a NUL byte")
	}
	if !strings.HasPrefix(value, "/") {
		return "", fail(400, "archive path must be absolute")
	}
	clean := path.Clean(value)
	if clean == "." || !strings.HasPrefix(clean, "/") {
		return "", fail(400, "archive path must be an absolute path in the container")
	}
	return clean, nil
}

func archivePathContents(value string) bool {
	trimmed := strings.TrimRight(value, "/")
	return trimmed == "/." || strings.HasSuffix(trimmed, "/.")
}

func archiveTarCommand(clean string, contents bool) ([]string, error) {
	if clean == "/" || contents {
		return []string{"tar", "-C", clean, "-cf", "-", "."}, nil
	}
	parent := path.Dir(clean)
	base := path.Base(clean)
	// Passing a leading dash as a tar member would be parsed as an option by
	// minimal tar implementations. Normal paths are unaffected.
	if base == "" || base == "." || base == ".." || strings.HasPrefix(base, "-") {
		return nil, fail(400, "archive path basename %q is not supported by the container tar backend", base)
	}
	return []string{"tar", "-C", parent, "-cf", "-", base}, nil
}

func archiveExtractCommand(clean string) []string {
	return []string{"tar", "-C", clean, "-xf", "-"}
}

type archiveCompression string

const (
	archiveCompressionIdentity archiveCompression = "identity"
	archiveCompressionGzip     archiveCompression = "gzip"
	archiveCompressionBzip2    archiveCompression = "bzip2"
	archiveCompressionXZ       archiveCompression = "xz"
)

var (
	gzipArchiveMagic  = []byte{0x1f, 0x8b, 0x08}
	bzip2ArchiveMagic = []byte("BZh")
	xzArchiveMagic    = []byte{0xfd, '7', 'z', 'X', 'Z', 0x00}
)

func detectArchiveCompression(prefix []byte) archiveCompression {
	switch {
	case bytes.HasPrefix(prefix, gzipArchiveMagic):
		return archiveCompressionGzip
	case bytes.HasPrefix(prefix, bzip2ArchiveMagic):
		return archiveCompressionBzip2
	case bytes.HasPrefix(prefix, xzArchiveMagic):
		return archiveCompressionXZ
	default:
		return archiveCompressionIdentity
	}
}

func decodeArchiveStream(compression archiveCompression, source io.Reader) (io.ReadCloser, error) {
	switch compression {
	case archiveCompressionIdentity:
		return io.NopCloser(source), nil
	case archiveCompressionGzip:
		reader, err := gzip.NewReader(source)
		if err != nil {
			return nil, err
		}
		return reader, nil
	case archiveCompressionBzip2:
		return io.NopCloser(bzip2.NewReader(source)), nil
	case archiveCompressionXZ:
		reader, err := xz.NewReader(source)
		if err != nil {
			return nil, err
		}
		return io.NopCloser(reader), nil
	default:
		return nil, fmt.Errorf("unsupported container archive compression %q", compression)
	}
}

func archivePathName(clean string) string {
	if clean == "/" {
		return "/"
	}
	return path.Base(clean)
}

func setArchiveStatHeader(w http.ResponseWriter, stat archivePathStat) error {
	payload, err := json.Marshal(stat)
	if err != nil {
		return fmt.Errorf("encode container path stat: %w", err)
	}
	w.Header().Set(archiveStatHeader, base64.StdEncoding.EncodeToString(payload))
	return nil
}

func (e *Engine) startArchiveTar(ctx context.Context, pod *core.Pod, c ContainerRecord, command []string) (*io.PipeReader, <-chan archiveExecResult, *cappedBuffer) {
	reader, writer := io.Pipe()
	result := make(chan archiveExecResult, 1)
	stderr := &cappedBuffer{limit: maxArchiveStderrBytes}
	go func() {
		code, err := e.runtime.Exec(ctx, ExecRequest{
			Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
			Command: command, Stdout: writer, Stderr: stderr,
		})
		if err != nil {
			_ = writer.CloseWithError(err)
		} else {
			_ = writer.Close()
		}
		result <- archiveExecResult{code: code, err: err, stderr: stderr.String()}
	}()
	return reader, result, stderr
}

func archiveReadFailure(code int, stderr string) error {
	message := strings.TrimSpace(stderr)
	if code == 127 {
		return fail(500, "container archive requires a tar executable in the container image PATH")
	}
	lower := strings.ToLower(message)
	if strings.Contains(lower, "no such file") || strings.Contains(lower, "not found") {
		return fail(404, "no such file or directory in container archive path")
	}
	if message == "" {
		return fail(400, "container archive tar command failed with exit code %d", code)
	}
	if len(message) > 2000 {
		message = message[:2000] + "..."
	}
	return fail(400, "container archive tar command failed: %s", message)
}

// archiveExecFailure classifies a remote-exec failure before falling back to
// its numeric exit code. Kubernetes reports a missing executable as a command
// start error with code -1 rather than a shell exit status, so treating every
// non-zero code as a tar failure would label a missing tar binary as a 400.
func archiveExecFailure(result archiveExecResult, fallback error) error {
	if result.err != nil {
		if errors.Is(result.err, context.Canceled) || errors.Is(result.err, context.DeadlineExceeded) {
			return fallback
		}
		message := strings.TrimSpace(result.err.Error())
		lower := strings.ToLower(message)
		if strings.Contains(lower, "executable file not found") || strings.Contains(lower, "not found in $path") ||
			(strings.Contains(lower, "tar") && strings.Contains(lower, "no such file or directory")) {
			return fail(500, "container archive requires a tar executable in the container image PATH")
		}
		if len(message) > 2000 {
			message = message[:2000] + "..."
		}
		if message == "" {
			return fail(500, "container archive tar command could not start")
		}
		return fail(500, "container archive tar command could not start: %s", message)
	}
	if result.code != 0 {
		return archiveReadFailure(result.code, result.stderr)
	}
	return fallback
}

// abortTarResponse terminates a tar stream whose 200 response has already
// started. Returning normally lets net/http write the terminal chunk, so a
// tar process that failed mid-stream would look like a complete archive to
// docker cp and docker export clients. Panicking with http.ErrAbortHandler
// makes the server drop the connection without that terminal chunk, so the
// client observes a truncated response instead of a silent success.
func abortTarResponse() {
	panic(http.ErrAbortHandler)
}

// readArchiveStat consumes only the prefix needed to learn the requested
// entry's stat. The returned prefix is the exact bytes that must be forwarded
// in a GET response, including any PAX/GNU extension records that precede the
// first real member.
func readArchiveStat(reader io.Reader, requestedName string) (archivePathStat, []byte, error) {
	block := make([]byte, 512)
	prefix := bytes.NewBuffer(nil)
	for int64(prefix.Len()) < maxArchiveMetadataBytes {
		if _, err := io.ReadFull(reader, block); err != nil {
			if errors.Is(err, io.EOF) {
				return archivePathStat{}, nil, fail(400, "container archive tar stream contained no entries")
			}
			return archivePathStat{}, nil, err
		}
		if isZeroArchiveBlock(block) {
			return archivePathStat{}, nil, fail(400, "container archive tar stream contained no entries")
		}
		if !validArchiveChecksum(block) {
			return archivePathStat{}, nil, fail(400, "container archive tar stream has an invalid header checksum")
		}
		_, _ = prefix.Write(block)

		typeflag := block[156]
		size, err := parseTarNumber(block[124:136])
		if err != nil || size < 0 {
			return archivePathStat{}, nil, fail(400, "container archive tar stream has an invalid member size")
		}
		if typeflag == 'x' || typeflag == 'g' || typeflag == 'L' || typeflag == 'K' {
			padded := (size + 511) &^ 511
			if padded > maxArchiveMetadataBytes-int64(prefix.Len()) {
				return archivePathStat{}, nil, fail(400, "container archive tar metadata exceeds the safety limit")
			}
			payload := make([]byte, padded)
			if _, err := io.ReadFull(reader, payload); err != nil {
				return archivePathStat{}, nil, err
			}
			_, _ = prefix.Write(payload)
			continue
		}

		mode, err := parseTarNumber(block[100:108])
		if err != nil || mode < 0 {
			return archivePathStat{}, nil, fail(400, "container archive tar stream has an invalid mode")
		}
		mtime, err := parseTarNumber(block[136:148])
		if err != nil {
			return archivePathStat{}, nil, fail(400, "container archive tar stream has an invalid mtime")
		}
		fileMode := os.FileMode(mode & 0o7777)
		switch typeflag {
		case '5':
			fileMode |= os.ModeDir
		case '2':
			fileMode |= os.ModeSymlink
		}
		stat := archivePathStat{
			Name: requestedName, Size: size, Mode: fileMode,
			Mtime: time.Unix(mtime, 0).UTC(), LinkTarget: tarString(block[157:257]),
		}
		return stat, prefix.Bytes(), nil
	}
	return archivePathStat{}, nil, fail(400, "container archive tar metadata exceeds the safety limit")
}

func (e *Engine) containerArchiveStat(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	value := r.URL.Query().Get("path")
	clean, err := normalizeArchivePath(value)
	if err != nil {
		return err
	}
	command, err := archiveTarCommand(clean, archivePathContents(value))
	if err != nil {
		return err
	}
	streamCtx, cancel := e.streamingContext(r.Context())
	reader, result, _ := e.startArchiveTar(streamCtx, pod, c, command)
	defer reader.Close()
	stat, _, readErr := readArchiveStat(reader, archivePathName(clean))
	cancel()
	_ = reader.Close()
	execResult := <-result
	if readErr != nil {
		return archiveExecFailure(execResult, readErr)
	}
	if err := setArchiveStatHeader(w, stat); err != nil {
		return err
	}
	w.WriteHeader(http.StatusOK)
	return nil
}

func (e *Engine) containerArchiveGet(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	value := r.URL.Query().Get("path")
	clean, err := normalizeArchivePath(value)
	if err != nil {
		return err
	}
	command, err := archiveTarCommand(clean, archivePathContents(value))
	if err != nil {
		return err
	}
	streamCtx, cancel := e.streamingContext(r.Context())
	defer cancel()
	reader, result, _ := e.startArchiveTar(streamCtx, pod, c, command)
	defer reader.Close()

	stat, prefix, readErr := readArchiveStat(reader, archivePathName(clean))
	if readErr != nil {
		cancel()
		_ = reader.Close()
		execResult := <-result
		return archiveExecFailure(execResult, readErr)
	}
	if err := setArchiveStatHeader(w, stat); err != nil {
		cancel()
		_ = reader.Close()
		<-result
		return err
	}
	w.Header().Set("Content-Type", "application/x-tar")
	w.WriteHeader(http.StatusOK)
	output := cancelOnErrorWriter{writer: w, cancel: cancel}
	if _, err := output.Write(prefix); err != nil {
		_ = reader.Close()
		<-result
		return nil
	}
	_, copyErr := io.Copy(output, reader)
	cancel()
	_ = reader.Close()
	execResult := <-result
	if copyErr != nil {
		return nil
	}
	if failure := archiveExecFailure(execResult, nil); failure != nil {
		// Headers and part of the archive may already have been sent. A normal
		// return would finish the chunked response cleanly, so abort the
		// connection to preserve the failure signal.
		e.logf("container archive %s:%s failed after streaming began: %v", c.Name, clean, failure)
		abortTarResponse()
	}
	return nil
}

func (e *Engine) containerArchivePut(w http.ResponseWriter, r *http.Request) error {
	// This route is intentionally not serialized by the global mutation lock
	// because it streams a request body, but it still mutates container state
	// and must not write into a Pod owned by a deleted root generation.
	if err := e.ensureRootAlive(r.Context()); err != nil {
		return err
	}
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	clean, err := normalizeArchivePath(r.URL.Query().Get("path"))
	if err != nil {
		return err
	}
	noOverwrite, err := archiveBoolOption(r.URL.Query().Get("noOverwriteDirNonDir"), "noOverwriteDirNonDir")
	if err != nil {
		return err
	}
	copyUIDGID, err := archiveBoolOption(r.URL.Query().Get("copyUIDGID"), "copyUIDGID")
	if err != nil {
		return err
	}
	maxBytes := e.cfg.ArchiveMaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultArchiveMaxBytes
	}
	wire, err := os.CreateTemp("", "dink-container-archive-*")
	if err != nil {
		return fmt.Errorf("create container archive staging file: %w", err)
	}
	wireName := wire.Name()
	defer func() {
		_ = wire.Close()
		_ = os.Remove(wireName)
	}()
	if err := wire.Chmod(0o600); err != nil {
		return fmt.Errorf("secure container archive staging file: %w", err)
	}
	body := http.MaxBytesReader(w, r.Body, maxBytes+1)
	written, copyErr := io.Copy(wire, body)
	var tooLarge *http.MaxBytesError
	if errors.As(copyErr, &tooLarge) || written > maxBytes {
		return fail(413, "container archive exceeds the configured %d byte limit", maxBytes)
	}
	if copyErr != nil {
		return fail(400, "read container archive: %v", copyErr)
	}
	if written == 0 {
		return fail(400, "container archive is empty")
	}
	if _, err := wire.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind container archive staging file: %w", err)
	}

	// Docker accepts an identity tar stream and the standard gzip, bzip2, and
	// xz wrappers. Decode every compressed stream into its own bounded staging
	// file so validation always sees the exact tar bytes that will be replayed
	// to the container; the container image therefore needs only plain tar.
	buffered := bufio.NewReader(wire)
	prefix, err := buffered.Peek(len(xzArchiveMagic))
	if err != nil && !errors.Is(err, io.EOF) {
		return fail(400, "read container archive compression header: %v", err)
	}
	compression := detectArchiveCompression(prefix)
	archive := wire
	if compression == archiveCompressionIdentity {
		if _, err := wire.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("rewind identity container archive staging file: %w", err)
		}
	} else {
		decoded, err := os.CreateTemp("", "dink-container-archive-decoded-*")
		if err != nil {
			return fmt.Errorf("create decoded container archive staging file: %w", err)
		}
		decodedName := decoded.Name()
		defer func() {
			_ = decoded.Close()
			_ = os.Remove(decodedName)
		}()
		if err := decoded.Chmod(0o600); err != nil {
			return fmt.Errorf("secure decoded container archive staging file: %w", err)
		}
		decoder, err := decodeArchiveStream(compression, buffered)
		if err != nil {
			return fail(400, "container archive is not a valid %s stream: %v", compression, err)
		}
		decodedBytes, decodeErr := io.Copy(decoded, io.LimitReader(decoder, maxBytes+1))
		closeErr := decoder.Close()
		if decodeErr != nil {
			return fail(400, "decompress container archive: %v", decodeErr)
		}
		if closeErr != nil {
			return fail(400, "finish container archive decompression: %v", closeErr)
		}
		if decodedBytes > maxBytes {
			return fail(413, "container archive decodes to more than the configured %d byte limit", maxBytes)
		}
		if _, err := decoded.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("rewind decoded container archive staging file: %w", err)
		}
		archive = decoded
	}
	members, err := validateContainerArchive(archive)
	if err != nil {
		return err
	}
	if noOverwrite {
		if err := e.checkArchiveConflicts(r.Context(), pod, c, clean, members); err != nil {
			return err
		}
	}
	if _, err := archive.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind validated container archive staging file: %w", err)
	}
	if copyUIDGID {
		uid, gid, applied, err := e.containerArchiveOwnership(r.Context(), pod, c)
		if err != nil {
			return err
		}
		if applied {
			rewritten, rewrittenName, err := rewriteContainerArchiveOwnership(archive, maxBytes, uid, gid)
			if err != nil {
				return err
			}
			archive = rewritten
			defer func() {
				_ = rewritten.Close()
				_ = os.Remove(rewrittenName)
			}()
		}
	}
	stderr := &cappedBuffer{limit: maxArchiveStderrBytes}
	code, runErr := e.runtime.Exec(r.Context(), ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
		Command: archiveExtractCommand(clean), Stdin: archive, Stderr: stderr,
	})
	if runErr != nil {
		return runErr
	}
	if code != 0 {
		return archiveReadFailure(code, stderr.String())
	}
	w.WriteHeader(http.StatusOK)
	return nil
}

func archiveBoolOption(raw, name string) (bool, error) {
	if raw == "" {
		return false, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fail(400, "invalid %s value %q", name, raw)
	}
	return value, nil
}

func (e *Engine) checkArchiveConflicts(ctx context.Context, pod *core.Pod, c ContainerRecord, clean string, members []archiveMember) error {
	const (
		maxBatchMembers = 512
		maxBatchBytes   = 32 << 10
		maxMemberBytes  = 1 << 20
	)
	batch := make([]string, 0, maxBatchMembers*2)
	batchBytes := len(clean) + len(archiveConflictCheckScript) + len("dink-archive-check")
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		command := append([]string{"/bin/sh", "-c", archiveConflictCheckScript, "dink-archive-check", clean}, batch...)
		stderr := &cappedBuffer{limit: maxArchiveStderrBytes}
		code, err := e.runtime.Exec(ctx, ExecRequest{
			Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
			Command: command, Stderr: stderr,
		})
		if err != nil {
			return err
		}
		if code == 0 {
			batch = batch[:0]
			batchBytes = len(clean) + len(archiveConflictCheckScript) + len("dink-archive-check")
			return nil
		}
		message := strings.TrimSpace(stderr.String())
		if code == archiveConflictExitCode {
			if message == "" {
				message = "container archive destination type conflict"
			}
			return fail(400, "%s", message)
		}
		if code == 126 || code == 127 {
			return fail(501, "container archive noOverwriteDirNonDir requires /bin/sh in the container image")
		}
		if message == "" {
			message = fmt.Sprintf("destination check exited with code %d", code)
		}
		return fail(400, "container archive destination check failed: %s", message)
	}
	for _, member := range members {
		if member.name == "." {
			continue
		}
		kind := "f"
		if member.directory {
			kind = "d"
		}
		memberBytes := len(kind) + len(member.name) + 2
		if memberBytes > maxMemberBytes {
			return fail(400, "container archive member path is too long for noOverwriteDirNonDir")
		}
		if len(batch) != 0 && (len(batch)/2 >= maxBatchMembers || batchBytes+memberBytes > maxBatchBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, kind, member.name)
		batchBytes += memberBytes
	}
	return flush()
}

func (e *Engine) containerArchiveOwnership(ctx context.Context, pod *core.Pod, c ContainerRecord) (int, int, bool, error) {
	user := strings.TrimSpace(c.Config.User)
	if user == "" {
		user = strings.TrimSpace(e.containerImageDefaults(ctx, c).User)
	}
	if user == "" {
		return 0, 0, false, nil
	}
	stdout := &cappedBuffer{limit: 4096}
	stderr := &cappedBuffer{limit: maxArchiveStderrBytes}
	code, err := e.runtime.Exec(ctx, ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: c.kubeContainer(),
		Command: []string{
			"/bin/sh", "-c", archiveOwnershipScript, "dink-archive-owner",
			user, "/etc/passwd", "/etc/group",
		},
		Stdout: stdout, Stderr: stderr,
	})
	if err != nil {
		return 0, 0, false, err
	}
	message := strings.TrimSpace(stderr.String())
	if code == 126 || code == 127 {
		return 0, 0, false, fail(501, "container archive copyUIDGID requires /bin/sh in the container image")
	}
	if code != 0 {
		if message == "" {
			message = fmt.Sprintf("ownership lookup exited with code %d", code)
		}
		return 0, 0, false, fail(400, "container archive copyUIDGID cannot resolve user %q: %s", user, message)
	}
	uidText, gidText, ok := strings.Cut(strings.TrimSpace(stdout.String()), ":")
	if !ok {
		return 0, 0, false, fail(500, "container archive copyUIDGID returned a malformed user identity")
	}
	uid, err := strconv.ParseUint(uidText, 10, 32)
	if err != nil {
		return 0, 0, false, fail(500, "container archive copyUIDGID returned an invalid user ID")
	}
	gid, err := strconv.ParseUint(gidText, 10, 32)
	if err != nil {
		return 0, 0, false, fail(500, "container archive copyUIDGID returned an invalid group ID")
	}
	return int(uid), int(gid), true, nil
}

func rewriteContainerArchiveOwnership(source io.Reader, maxBytes int64, uid, gid int) (*os.File, string, error) {
	output, err := os.CreateTemp("", "dink-container-archive-owner-*")
	if err != nil {
		return nil, "", fmt.Errorf("create ownership container archive staging file: %w", err)
	}
	name := output.Name()
	cleanup := func() {
		_ = output.Close()
		_ = os.Remove(name)
	}
	if err := output.Chmod(0o600); err != nil {
		cleanup()
		return nil, "", fmt.Errorf("secure ownership container archive staging file: %w", err)
	}
	limited := &archiveLimitedWriter{writer: output, remaining: maxBytes}
	writer := tar.NewWriter(limited)
	reader := tar.NewReader(source)
	entries := 0
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			cleanup()
			return nil, "", fail(400, "container archive is not a valid tar stream: %v", err)
		}
		entries++
		if entries > maxArchiveEntries {
			cleanup()
			return nil, "", fail(413, "container archive contains too many members")
		}
		header.Uid, header.Gid = uid, gid
		header.Uname, header.Gname = "", ""
		clearArchiveOwnershipPAX(header)
		if err := writer.WriteHeader(header); err != nil {
			cleanup()
			if errors.Is(err, errArchiveRewriteLimit) {
				return nil, "", fail(413, "rewritten container archive exceeds the configured %d byte limit", maxBytes)
			}
			return nil, "", fmt.Errorf("write ownership container archive header: %w", err)
		}
		if _, err := io.Copy(writer, reader); err != nil {
			cleanup()
			if errors.Is(err, errArchiveRewriteLimit) {
				return nil, "", fail(413, "rewritten container archive exceeds the configured %d byte limit", maxBytes)
			}
			return nil, "", fmt.Errorf("copy ownership container archive member: %w", err)
		}
	}
	if err := writer.Close(); err != nil {
		cleanup()
		if errors.Is(err, errArchiveRewriteLimit) {
			return nil, "", fail(413, "rewritten container archive exceeds the configured %d byte limit", maxBytes)
		}
		return nil, "", fmt.Errorf("finish ownership container archive: %w", err)
	}
	if _, err := output.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, "", fmt.Errorf("rewind ownership container archive staging file: %w", err)
	}
	return output, name, nil
}

func clearArchiveOwnershipPAX(header *tar.Header) {
	for _, key := range []string{
		"uid", "gid", "uname", "gname",
		"Uid", "Gid", "Uname", "Gname",
		"SCHILY.uid", "SCHILY.gid", "UNIX.uid", "UNIX.gid",
	} {
		delete(header.PAXRecords, key)
	}
}

func validateContainerArchive(archive io.Reader) ([]archiveMember, error) {
	reader := tar.NewReader(archive)
	entries := 0
	members := []archiveMember{}
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fail(400, "container archive is not a valid tar stream: %v", err)
		}
		entries++
		if entries > maxArchiveEntries {
			return nil, fail(413, "container archive contains too many members")
		}
		cleaned, err := validateArchiveMember(header)
		if err != nil {
			return nil, err
		}
		if cleaned == "." && header.Typeflag != tar.TypeDir {
			return nil, fail(400, "container archive root member must be a directory")
		}
		members = append(members, archiveMember{name: cleaned, directory: header.Typeflag == tar.TypeDir})
	}
	if entries == 0 {
		return nil, fail(400, "container archive contains no members")
	}
	return members, nil
}

func validateArchiveMember(header *tar.Header) (string, error) {
	name := header.Name
	if name == "" || strings.ContainsRune(name, 0) {
		return "", fail(400, "container archive contains an empty or invalid member name")
	}
	if strings.HasPrefix(name, "/") {
		return "", fail(400, "container archive contains an absolute member path")
	}
	for _, component := range strings.Split(name, "/") {
		if component == ".." {
			return "", fail(400, "container archive member %q escapes the destination directory", name)
		}
	}
	cleaned := path.Clean(name)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fail(400, "container archive member %q escapes the destination directory", name)
	}
	switch header.Typeflag {
	case tar.TypeReg, tar.TypeRegA, tar.TypeDir:
		// These are safe to extract below the destination directory.
	case tar.TypeSymlink, tar.TypeLink:
		return "", fail(400, "container archive symlink and hardlink members are not supported by dink")
	case tar.TypeChar, tar.TypeBlock, tar.TypeFifo:
		return "", fail(400, "container archive contains an unsupported device or FIFO member")
	default:
		return "", fail(400, "container archive contains an unsupported member type %q", string(header.Typeflag))
	}
	return cleaned, nil
}

func isZeroArchiveBlock(block []byte) bool {
	for _, value := range block {
		if value != 0 {
			return false
		}
	}
	return true
}

func validArchiveChecksum(block []byte) bool {
	expected, err := parseTarNumber(block[148:156])
	if err != nil {
		return false
	}
	var actual int64
	for index, value := range block {
		if index >= 148 && index < 156 {
			actual += int64(' ')
		} else {
			actual += int64(value)
		}
	}
	return actual == expected
}

func parseTarNumber(field []byte) (int64, error) {
	if len(field) == 0 {
		return 0, errors.New("empty tar numeric field")
	}
	if field[0]&0x80 != 0 {
		var value int64
		for index, current := range field {
			if index == 0 {
				current &= 0x7f
			}
			value = value*256 + int64(current)
		}
		if field[0]&0x40 != 0 {
			value -= int64(1) << (uint(len(field))*8 - 1)
		}
		return value, nil
	}
	text := strings.Trim(string(field), " \x00")
	if text == "" {
		return 0, nil
	}
	return strconv.ParseInt(text, 8, 64)
}

func tarString(field []byte) string {
	if index := bytes.IndexByte(field, 0); index >= 0 {
		field = field[:index]
	}
	return string(field)
}
