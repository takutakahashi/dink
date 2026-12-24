package engine

import (
	"io"
	"net/http"
	"path"
	"sort"
	"strings"
)

// exportExcludeMembers returns archive-relative members (for example "./proc")
// that a container export must not descend into.
//
// dink runs `tar` inside the live container, so unlike Docker's daemon-side
// export it would otherwise walk procfs/sysfs and the contents of every
// mounted volume, bind, config, secret, and tmpfs. Docker export omits volume
// data and never archives the live pseudo-filesystems. The mount metadata here
// is the same stored HostConfig that materialized the Pod, so each excluded
// member corresponds to a verified mount. The underlying image directory
// hidden by a mount is not recoverable from inside the container and is
// therefore absent from the archive rather than replaced with stale content.
func exportExcludeMembers(c ContainerRecord) []string {
	seen := map[string]struct{}{}
	var members []string
	add := func(target string) {
		target = strings.TrimSpace(target)
		if target == "" || !strings.HasPrefix(target, "/") {
			return
		}
		target = path.Clean(target)
		if target == "/" {
			// A mount over the root filesystem has no separate boundary to
			// exclude; skipping keeps the archive from collapsing entirely.
			return
		}
		member := "." + target
		if _, ok := seen[member]; ok {
			return
		}
		seen[member] = struct{}{}
		members = append(members, member)
	}

	// Live pseudo-filesystems provided by the kernel/kubelet, and dink's own
	// shared-network gate volume, are not part of the container rootfs.
	add("/proc")
	add("/sys")
	add("/dev")
	add(gateReservedPathRoot)
	// Kubernetes injects these as mounts just as Docker does for
	// /etc/hosts, /etc/hostname and /etc/resolv.conf. Docker export omits
	// bind-mounted files, so the archive must not contain their generated
	// contents (which would otherwise leak Pod-specific names/addresses).
	add("/etc/hosts")
	add("/etc/hostname")
	add("/etc/resolv.conf")

	for _, bind := range c.Config.HostConfig.Binds {
		if mount, err := parseBind(bind); err == nil {
			add(mount.Target)
		}
	}
	for _, mount := range c.Config.HostConfig.Mounts {
		add(mount.Target)
	}
	for target := range c.Config.HostConfig.Tmpfs {
		add(target)
	}

	sort.Strings(members)
	return members
}

// tarEscapeGlob escapes characters that tar's --exclude treats as glob
// metacharacters so a legitimate mount path is matched literally.
func tarEscapeGlob(member string) string {
	var b strings.Builder
	for _, r := range member {
		switch r {
		case '\\', '*', '?', '[':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// exportTarCommand builds the argv used to stream the container root
// filesystem from root. excludeMembers are archive-relative ("./name").
func exportTarCommand(excludeMembers []string) []string {
	return exportTarCommandAt("/", excludeMembers)
}

// exportTarCommandAt is exportTarCommand with an explicit root, which tests
// use to exercise real tar semantics against a temporary directory tree.
func exportTarCommandAt(root string, excludeMembers []string) []string {
	argv := []string{"tar"}
	for _, member := range excludeMembers {
		argv = append(argv, "--exclude="+tarEscapeGlob(member))
	}
	argv = append(argv, "-C", root, "-cf", "-", ".")
	return argv
}

// exportContainer streams a tar archive of the running container filesystem.
// Kubernetes does not expose a container rootfs to the daemon, so the archive
// is produced by a tar process inside the owned workload container. This is
// intentionally the same trust boundary as docker cp: dink never reads the
// daemon or node filesystem on the client's behalf.
func (e *Engine) exportContainer(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.runningPod(r.Context(), c)
	if err != nil {
		return err
	}
	command := exportTarCommand(exportExcludeMembers(c))
	streamCtx, cancel := e.streamingContext(r.Context())
	defer cancel()
	reader, result, _ := e.startArchiveTar(streamCtx, pod, c, command)
	defer reader.Close()

	// Wait for the first tar header before committing to a 200 response. This
	// lets a missing tar executable or a failed exec return a real Docker error
	// instead of an empty archive with a success status.
	_, prefix, readErr := readArchiveStat(reader, "/")
	if readErr != nil {
		cancel()
		_ = reader.Close()
		execResult := <-result
		if execResult.code != 0 {
			return archiveReadFailure(execResult.code, execResult.stderr)
		}
		return readErr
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
	if execResult.code != 0 {
		// The response body has already started. Closing the connection is the
		// only honest signal available; do not append an error to the tar stream.
		e.logf("container export %s failed after streaming began: %v", c.Name, archiveReadFailure(execResult.code, execResult.stderr))
	}
	return nil
}
