package engine

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// A Kubernetes Secret is subject to the API server's object size limit.
	// Base64 encoding, keys, and metadata are not free, so keep the raw
	// snapshot well below 1 MiB unless the operator explicitly raises it.
	defaultBindSourceMaxBytes int64 = 512 << 10
	maxBindSourceFiles              = 4096
	maxBindPathLength               = 4096
)

type bindSnapshotFile struct {
	path       string
	data       []byte
	executable bool
}

type bindSnapshot struct {
	directory  bool
	files      []bindSnapshotFile
	executable bool
}

type bindRootHandle struct {
	path string
	root *os.Root
}

// openBindRoots resolves operator-authorized bind source roots once at
// startup and pins the directory handle. All snapshots use the pinned handle,
// so replacing the configured path (or an ancestor) with a symlink after
// startup cannot redirect reads outside the originally authorized tree.
func openBindRoots(values []string) ([]*bindRootHandle, error) {
	result := make([]*bindRootHandle, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		absolute, err := filepath.Abs(value)
		if err != nil {
			closeBindRoots(result)
			return nil, fmt.Errorf("bind source root %q: %w", value, err)
		}
		resolved, err := filepath.EvalSymlinks(absolute)
		if err != nil {
			closeBindRoots(result)
			return nil, fmt.Errorf("bind source root %q: %w", value, err)
		}
		info, err := os.Stat(resolved)
		if err != nil {
			closeBindRoots(result)
			return nil, fmt.Errorf("bind source root %q: %w", value, err)
		}
		if !info.IsDir() {
			closeBindRoots(result)
			return nil, fmt.Errorf("bind source root %q is not a directory", value)
		}
		if resolved == string(filepath.Separator) {
			closeBindRoots(result)
			return nil, fmt.Errorf("bind source root / is too broad; authorize a narrower directory")
		}
		if seen[resolved] {
			continue
		}
		root, err := os.OpenRoot(resolved)
		if err != nil {
			closeBindRoots(result)
			return nil, fmt.Errorf("bind source root %q: %w", value, err)
		}
		seen[resolved] = true
		result = append(result, &bindRootHandle{path: resolved, root: root})
	}
	return result, nil
}

func closeBindRoots(roots []*bindRootHandle) {
	for _, handle := range roots {
		_ = handle.root.Close()
	}
}

func (e *Engine) bindSourcePath(source string) (*bindRootHandle, string, error) {
	if !filepath.IsAbs(source) {
		return nil, "", fmt.Errorf("bind source %q must be an absolute path", source)
	}
	clean := filepath.Clean(source)
	var best *bindRootHandle
	for _, root := range e.bindRoots {
		if clean == root.path || strings.HasPrefix(clean, root.path+string(filepath.Separator)) {
			if best == nil || len(root.path) > len(best.path) {
				best = root
			}
		}
	}
	if best == nil {
		return nil, "", fmt.Errorf("bind source %q is outside the daemon-authorized --bind-source-root roots", source)
	}
	rel, err := filepath.Rel(best.path, clean)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, "", fmt.Errorf("bind source %q is outside its authorized root", source)
	}
	return best, rel, nil
}

func (e *Engine) validateReadOnlyBind(source, target string, readOnly bool, options *BindOptions) error {
	if source == "" || target == "" {
		return fail(400, "bind source and target are required")
	}
	if !filepath.IsAbs(source) {
		return fail(400, "bind source %q must be an absolute path", source)
	}
	if !filepath.IsAbs(target) {
		return fail(400, "bind target must be an absolute path")
	}
	if !readOnly {
		return fail(400, "writable host bind mounts are not supported; dink snapshots read-only sources into Kubernetes Secrets. Use a named volume for writable data")
	}
	if options != nil {
		if options.Propagation != "" && options.Propagation != "rprivate" {
			return fail(400, "bind propagation is not supported; dink materializes a read-only snapshot")
		}
		if options.NonRecursive || options.CreateMountpoint || options.ReadOnlyNonRecursive || options.ReadOnlyForceRecursive {
			return fail(400, "bind options are not supported; dink materializes a read-only snapshot")
		}
	}
	// A source below an operator-mapped PVC root stays a live PVC projection
	// even when read-only, so host edits remain visible and writes fail at the
	// mount. Snapshot roots are only a fallback for sources outside every
	// mapping.
	if _, _, ok := e.mappedBindFor(source); ok {
		return nil
	}
	if len(e.bindRoots) == 0 {
		return fail(400, "host bind sources require an explicit daemon --bind-source-root (or an authorized --bind-pvc-mapping for a live PVC projection)")
	}
	if _, _, err := e.bindSourcePath(source); err != nil {
		return fail(400, "%v", err)
	}
	return nil
}

func (e *Engine) loadBindSnapshot(source string) (bindSnapshot, error) {
	handle, rel, err := e.bindSourcePath(source)
	if err != nil {
		return bindSnapshot{}, fail(400, "%v", err)
	}
	root := handle.root

	if err := rejectBindSymlinkPath(root, rel); err != nil {
		return bindSnapshot{}, fail(400, "bind source %q: %v", source, err)
	}
	info, err := root.Lstat(rel)
	if err != nil {
		return bindSnapshot{}, fail(400, "read bind source %q: %v", source, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return bindSnapshot{}, fail(400, "bind source %q is a symbolic link; symlinks are not supported", source)
	}
	limit := e.cfg.BindSourceMaxBytes
	if limit <= 0 {
		limit = defaultBindSourceMaxBytes
	}
	if info.Mode().IsRegular() {
		if info.Size() > limit {
			return bindSnapshot{}, fail(400, "bind source %q exceeds the %d-byte snapshot limit", source, limit)
		}
		data, err := readBindFile(root, rel, limit)
		if err != nil {
			return bindSnapshot{}, fail(400, "read bind source %q: %v", source, err)
		}
		return bindSnapshot{files: []bindSnapshotFile{{path: "content", data: data, executable: info.Mode()&0o111 != 0}}, executable: info.Mode()&0o111 != 0}, nil
	}
	if !info.IsDir() {
		return bindSnapshot{}, fail(400, "bind source %q is not a regular file or directory", source)
	}

	snapshot := bindSnapshot{directory: true}
	var total int64
	err = fs.WalkDir(root.FS(), rel, func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return fmt.Errorf("read %q: %w", name, walkErr)
		}
		if name == rel {
			return nil
		}
		relative := name
		if rel != "." {
			relative = strings.TrimPrefix(name, rel+"/")
		} else {
			relative = strings.TrimPrefix(name, "./")
		}
		entryInfo, err := entry.Info()
		if err != nil {
			return fmt.Errorf("stat %q: %w", relative, err)
		}
		if entryInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("bind source contains a symbolic link at %q; symlinks are not supported", relative)
		}
		if entryInfo.IsDir() {
			return nil
		}
		if !entryInfo.Mode().IsRegular() {
			return fmt.Errorf("bind source contains an unsupported file type at %q", relative)
		}
		if len(relative) > maxBindPathLength {
			return fmt.Errorf("bind source path %q is too long", relative)
		}
		if len(snapshot.files) >= maxBindSourceFiles {
			return fmt.Errorf("bind source contains more than %d files", maxBindSourceFiles)
		}
		if entryInfo.Size() > limit-total {
			return fmt.Errorf("bind source exceeds the %d-byte snapshot limit", limit)
		}
		data, err := readBindFile(root, name, limit-total)
		if err != nil {
			return fmt.Errorf("read %q: %w", relative, err)
		}
		total += int64(len(data))
		executable := entryInfo.Mode()&0o111 != 0
		if executable {
			snapshot.executable = true
		}
		snapshot.files = append(snapshot.files, bindSnapshotFile{path: filepath.ToSlash(relative), data: data, executable: executable})
		return nil
	})
	if err != nil {
		return bindSnapshot{}, fail(400, "snapshot bind source %q: %v", source, err)
	}
	return snapshot, nil
}

func rejectBindSymlinkPath(root *os.Root, rel string) error {
	rel = filepath.Clean(rel)
	if rel == "." {
		return nil
	}
	parts := strings.Split(rel, string(filepath.Separator))
	prefix := ""
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if prefix == "" {
			prefix = part
		} else {
			prefix = filepath.Join(prefix, part)
		}
		info, err := root.Lstat(prefix)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("path component %q is a symbolic link; symlinks are not supported", prefix)
		}
	}
	return nil
}

func readBindFile(root *os.Root, name string, limit int64) ([]byte, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("snapshot limit exceeded")
	}
	file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("snapshot limit exceeded")
	}
	return data, nil
}

func bindSnapshotMode(snapshot bindSnapshot) *int32 {
	mode := int32(0o444)
	if snapshot.executable {
		mode = 0o555
	}
	return &mode
}

// projectReadOnlyBind snapshots a daemon-authorized read-only source into a
// Pod-scoped Kubernetes Secret. With materialize=false it only validates the
// source; container create uses that path and start materializes the Secret.
func (e *Engine) projectReadOnlyBind(ctx context.Context, containerID string, index int, source, target string, readOnly bool, options *BindOptions, materialize bool) (core.VolumeMount, core.VolumeSource, error) {
	if err := e.validateReadOnlyBind(source, target, readOnly, options); err != nil {
		return core.VolumeMount{}, core.VolumeSource{}, err
	}
	if _, _, ok := e.mappedBindFor(source); ok {
		return e.projectMappedBind(ctx, source, target, true, options)
	}
	snapshot, err := e.loadBindSnapshot(source)
	if err != nil {
		return core.VolumeMount{}, core.VolumeSource{}, err
	}
	identity := fmt.Sprintf("%s/%d/%s", containerID, index, target)
	name := e.metadata("mount", identity).Name
	mount := core.VolumeMount{MountPath: target, ReadOnly: true}
	sourceVolume := core.VolumeSource{Secret: &core.SecretVolumeSource{SecretName: name, DefaultMode: bindSnapshotMode(snapshot)}}
	if snapshot.directory {
		items := make([]core.KeyToPath, 0, len(snapshot.files))
		for i, file := range snapshot.files {
			items = append(items, core.KeyToPath{Key: fmt.Sprintf("f%d", i), Path: file.path})
		}
		sourceVolume.Secret.Items = items
	} else {
		mount.SubPath = "content"
	}
	if !materialize {
		return mount, sourceVolume, nil
	}

	data := map[string][]byte{}
	if snapshot.directory {
		for i, file := range snapshot.files {
			data[fmt.Sprintf("f%d", i)] = file.data
		}
	} else {
		data["content"] = snapshot.files[0].data
	}
	objectMeta := e.metadata("mount", identity)
	objectMeta.Labels[containerLabel] = shortID(containerID)
	if err := e.upsertMountSecret(ctx, objectMeta, data); err != nil {
		return core.VolumeMount{}, core.VolumeSource{}, err
	}
	return mount, sourceVolume, nil
}

func (e *Engine) upsertMountSecret(ctx context.Context, objectMeta meta.ObjectMeta, data map[string][]byte) error {
	secrets := e.client.CoreV1().Secrets(e.namespace)
	existing, err := secrets.Get(ctx, objectMeta.Name, meta.GetOptions{})
	if err == nil {
		if !e.owns(existing, "mount") || existing.Labels[containerLabel] != objectMeta.Labels[containerLabel] {
			return fail(409, "mount Secret name is occupied by an unowned object")
		}
		copy := existing.DeepCopy()
		copy.Type = core.SecretTypeOpaque
		copy.Data = data
		_, err = secrets.Update(ctx, copy, meta.UpdateOptions{})
		return err
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	secret := &core.Secret{ObjectMeta: objectMeta, Type: core.SecretTypeOpaque, Data: data}
	_, err = secrets.Create(ctx, secret, meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		existing, getErr := secrets.Get(ctx, objectMeta.Name, meta.GetOptions{})
		if getErr != nil {
			return getErr
		}
		if !e.owns(existing, "mount") || existing.Labels[containerLabel] != objectMeta.Labels[containerLabel] {
			return fail(409, "mount Secret name is occupied by an unowned object")
		}
		copy := existing.DeepCopy()
		copy.Type = core.SecretTypeOpaque
		copy.Data = data
		_, err = secrets.Update(ctx, copy, meta.UpdateOptions{})
	}
	return err
}

func (e *Engine) removeMountSecrets(ctx context.Context, containerID string) error {
	selector := e.ownedSelector("mount") + "," + containerLabel + "=" + shortID(containerID)
	list, err := e.client.CoreV1().Secrets(e.namespace).List(ctx, meta.ListOptions{LabelSelector: selector})
	if err != nil {
		return err
	}
	for i := range list.Items {
		secret := &list.Items[i]
		if !e.owns(secret, "mount") || secret.Labels[containerLabel] != shortID(containerID) {
			continue
		}
		err := e.client.CoreV1().Secrets(e.namespace).Delete(ctx, secret.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &secret.UID}})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// podHasMountSecrets reports whether a pod spec will mount any Secret-backed
// snapshot volume. Container records persist this at create/start so a plain
// container delete does not need Secret list permission when no snapshot could
// exist.
func podHasMountSecrets(pod *core.Pod) bool {
	for _, volume := range pod.Spec.Volumes {
		if volume.Secret != nil {
			return true
		}
	}
	return false
}

// cleanupMountSecrets removes snapshot Secrets only when the container could
// have created them. The record flag is authoritative for new records; the
// HostConfig fallback keeps cleanup correct for records written by older dink
// versions that did not persist the flag.
func (e *Engine) cleanupMountSecrets(ctx context.Context, c ContainerRecord) error {
	if !c.MountSecrets && !e.configCouldCreateMountSecrets(c.Config.HostConfig) {
		return nil
	}
	return e.removeMountSecrets(ctx, c.ID)
}

func (e *Engine) configCouldCreateMountSecrets(h HostConfig) bool {
	for _, value := range h.Binds {
		mount, err := parseBind(value)
		if err != nil {
			// The record should only exist for a valid create request, but a
			// parse failure here must not silently skip real cleanup.
			return true
		}
		if mount.Type == "bind" && mount.ReadOnly && e.bindUsesSnapshot(mount.Source) {
			return true
		}
	}
	for _, mount := range h.Mounts {
		bind := strings.EqualFold(mount.Type, "bind") || (mount.Type == "" && filepath.IsAbs(mount.Source))
		if bind && mount.ReadOnly && e.bindUsesSnapshot(mount.Source) {
			return true
		}
	}
	return false
}

func (e *Engine) bindUsesSnapshot(source string) bool {
	if _, _, ok := e.mappedBindFor(source); ok {
		return false
	}
	return true
}
