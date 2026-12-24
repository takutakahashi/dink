package engine

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"strings"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	core "k8s.io/api/core/v1"
)

// Docker's filesystem change kinds. The wire values are part of the Engine
// API, so they must not be renumbered.
const (
	changeModify = 0
	changeAdd    = 1
	changeDelete = 2
)

const (
	// A diff holds two metadata trees plus one layer at a time. Bound the
	// entry count so an image with an adversarial number of members fails
	// explicitly instead of exhausting the daemon heap.
	maxContainerDiffEntries = 200000
	// Bound the total uncompressed layer bytes read while reconstructing the
	// base image. This is a safety cap, not a claim about supported image
	// sizes; ordinary images are far below it.
	maxContainerDiffBytes = int64(8 << 30)
)

type containerChange struct {
	Path string `json:"Path"`
	Kind int    `json:"Kind"`
}

type diffFileType uint8

const (
	diffRegular diffFileType = iota
	diffDirectory
	diffSymlink
	diffDevice
	diffFIFO
	diffOther
)

// diffEntry is the subset of stat metadata Docker compares for docker diff.
// It intentionally excludes inode, ctime, block size, and link target text:
// Moby's ChangesDirs compares mode, uid, gid, rdev, and (for non-directories)
// size and mtime.
type diffEntry struct {
	typ      diffFileType
	perm     int64
	uid      int
	gid      int
	devMajor int64
	devMinor int64
	size     int64
	mtime    time.Time
	linkname string
	hardlink bool
	// unknown marks a directory synthesized only to keep the tree connected
	// when a tar omitted its parent entry. Its stat metadata is not evidence
	// of a change.
	unknown bool
}

type diffWhiteout struct {
	opaque bool
	// path is the removed path, or the affected directory for an opaque
	// whiteout.
	path string
}

// containerChanges implements GET /containers/{id}/changes.
//
// A running dink container has a writable root filesystem, but it lives in the
// owned Kubernetes Pod rather than in a daemon-side layer. The diff therefore
// has two runtime-neutral halves:
//
//   - the base image filesystem is reconstructed from the immutable registry
//     digest recorded for the image, applying layer tars and whiteouts; and
//   - the live rootfs is streamed as metadata from the owned Pod with the same
//     tar exclusions used by docker export.
//
// Stopped containers are reported explicitly because stop deletes the Pod and
// its writable filesystem.
func (e *Engine) containerChanges(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	pod, err := e.podFor(r.Context(), c)
	if err != nil {
		return err
	}
	if pod == nil {
		return fail(409, "container %s has no retained filesystem; docker diff requires a running container because stop deletes its Kubernetes pod", c.Name)
	}
	if !e.stateFor(r.Context(), c, pod).Running {
		return fail(409, "container %s is not running; docker diff can only compare the filesystem of a running container", c.Name)
	}
	if pod.UID == "" {
		return fail(409, "container %s has no stable Kubernetes UID", c.Name)
	}

	imageRef := strings.TrimSpace(c.ImageID)
	if imageRef == "" {
		imageRef = strings.TrimSpace(c.ImageRef)
	}
	if imageRef == "" {
		imageRef = strings.TrimSpace(c.Config.Image)
	}
	if imageRef == "" {
		return fail(409, "container %s has no recorded base image for a filesystem diff", c.Name)
	}
	image, err := e.findImagePlatform(r.Context(), imageRef, containerPlatform(c))
	if err != nil {
		return err
	}

	base, err := e.registryBaseDiffEntries(r.Context(), image, c)
	if err != nil {
		return err
	}
	live, err := e.liveDiffEntries(r.Context(), pod, c)
	if err != nil {
		return err
	}

	ensureDiffParents(base)
	ensureDiffParents(live)
	excluded := diffExcludedPaths(c)
	filterDiffExcluded(base, excluded)
	filterDiffExcluded(live, excluded)
	resolveDiffHardlinks(base)
	resolveDiffHardlinks(live)

	jsonResponse(w, http.StatusOK, computeContainerDiff(base, live))
	return nil
}

func diffEntryFromTarHeader(header *tar.Header) *diffEntry {
	entry := &diffEntry{
		perm:     header.Mode & 0o7777,
		uid:      header.Uid,
		gid:      header.Gid,
		mtime:    header.ModTime,
		devMajor: header.Devmajor,
		devMinor: header.Devminor,
		size:     header.Size,
	}
	switch header.Typeflag {
	case tar.TypeDir:
		entry.typ = diffDirectory
	case tar.TypeSymlink:
		// lstat(2) reports the length of the link target as Size.
		entry.typ = diffSymlink
		entry.linkname = header.Linkname
		entry.size = int64(len(header.Linkname))
	case tar.TypeChar, tar.TypeBlock:
		entry.typ = diffDevice
		entry.size = 0
	case tar.TypeFifo:
		entry.typ = diffFIFO
		entry.size = 0
	case tar.TypeLink:
		entry.typ = diffRegular
		entry.linkname = header.Linkname
		entry.hardlink = true
		// The tar size for a hardlink is zero, but stat reports the target's
		// size. Resolve after the full tree is known.
		entry.size = 0
	case tar.TypeReg, tar.TypeRegA:
		entry.typ = diffRegular
	default:
		entry.typ = diffOther
	}
	return entry
}

// normalizeDiffPath converts a tar member name into the absolute slash path
// Docker reports. Root and empty names are skipped.
func normalizeDiffPath(name string) (string, bool) {
	name = strings.TrimPrefix(name, "./")
	name = "/" + strings.TrimPrefix(name, "/")
	clean := path.Clean(name)
	if clean == "/" {
		return "", false
	}
	return clean, true
}

// diffWhiteoutMeta reports AUFS bookkeeping entries that are not filesystem
// content. The opaque marker is handled separately by the caller.
func diffWhiteoutMeta(name string) bool {
	for _, part := range strings.Split(strings.TrimPrefix(name, "/"), "/") {
		if part == ".wh..wh..opq" {
			continue
		}
		if strings.HasPrefix(part, ".wh..wh.") {
			return true
		}
	}
	return false
}

// readDiffLayer consumes one image layer's tar and returns its regular
// entries and whiteouts. Whiteouts are returned separately because an opaque
// marker must be applied before entries from the same layer, regardless of tar
// member order.
func readDiffLayer(reader io.Reader) (map[string]*diffEntry, []diffWhiteout, error) {
	entries := map[string]*diffEntry{}
	var whiteouts []diffWhiteout
	tr := tar.NewReader(reader)
	for {
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, err
		}
		name, ok := normalizeDiffPath(header.Name)
		if !ok || diffWhiteoutMeta(name) {
			continue
		}
		base := path.Base(name)
		switch {
		case base == ".wh..wh..opq":
			whiteouts = append(whiteouts, diffWhiteout{opaque: true, path: path.Dir(name)})
		case strings.HasPrefix(base, ".wh."):
			whiteouts = append(whiteouts, diffWhiteout{path: path.Join(path.Dir(name), strings.TrimPrefix(base, ".wh."))})
		default:
			entries[name] = diffEntryFromTarHeader(header)
		}
	}
	return entries, whiteouts, nil
}

// applyDiffLayer applies one layer to the flattened base filesystem.
func applyDiffLayer(filesystem map[string]*diffEntry, entries map[string]*diffEntry, whiteouts []diffWhiteout) error {
	for _, whiteout := range whiteouts {
		if whiteout.opaque {
			removeDiffDescendants(filesystem, whiteout.path)
			continue
		}
		removeDiffPath(filesystem, whiteout.path)
	}
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		entry := entries[name]
		if parent := path.Dir(name); parent != "/" {
			if existing, ok := filesystem[parent]; ok && existing.typ != diffDirectory {
				// A child cannot live below a non-directory. Ignore malformed
				// layer content instead of building an impossible tree.
				continue
			}
		}
		if existing, ok := filesystem[name]; ok && existing.typ == diffDirectory && entry.typ != diffDirectory {
			removeDiffDescendants(filesystem, name)
		}
		filesystem[name] = entry
		if len(filesystem) > maxContainerDiffEntries {
			return fmt.Errorf("base image filesystem exceeds the %d entry diff limit", maxContainerDiffEntries)
		}
	}
	return nil
}

func removeDiffPath(filesystem map[string]*diffEntry, target string) {
	delete(filesystem, target)
	removeDiffDescendants(filesystem, target)
}

func removeDiffDescendants(filesystem map[string]*diffEntry, parent string) {
	prefix := parent + "/"
	if parent == "/" {
		prefix = "/"
	}
	for name := range filesystem {
		if strings.HasPrefix(name, prefix) {
			delete(filesystem, name)
		}
	}
}

// registryBaseDiffEntries flattens the image's registry layers into base
// filesystem metadata. It reads only the immutable manifest digest and never
// accepts a mutable user tag.
func (e *Engine) registryBaseDiffEntries(ctx context.Context, image ImageRecord, c ContainerRecord) (map[string]*diffEntry, error) {
	reference, err := imageManifestReference(image)
	if err != nil {
		return nil, fail(501, "docker diff requires the base image layers to be readable from the registry: %v", err)
	}
	auth, err := e.imageSaveRegistryAuth(ctx, image, reference)
	if err != nil {
		return nil, err
	}
	options := []remote.Option{remote.WithContext(ctx), remote.WithAuth(auth)}
	if platform := diffPlatform(c, image); !platform.IsZero() {
		options = append(options, remote.WithPlatform(v1.Platform{
			OS: platform.OS, Architecture: platform.Architecture, Variant: platform.Variant,
		}))
	}
	fetched, err := remote.Image(reference, options...)
	if err != nil {
		return nil, fail(502, "read base image %s from its immutable registry digest: %v", image.ID, err)
	}
	layers, err := fetched.Layers()
	if err != nil {
		return nil, fail(502, "list base image layers for %s: %v", image.ID, err)
	}

	filesystem := map[string]*diffEntry{}
	var readBytes int64
	for index, layer := range layers {
		reader, err := layer.Uncompressed()
		if err != nil {
			return nil, fail(502, "read base image layer %d for %s: %v", index, image.ID, err)
		}
		remaining := maxContainerDiffBytes - readBytes
		if remaining <= 0 {
			_ = reader.Close()
			return nil, fail(413, "base image filesystem exceeds the %d byte diff limit", maxContainerDiffBytes)
		}
		counter := &countingReader{reader: reader}
		entries, whiteouts, readErr := readDiffLayer(io.LimitReader(counter, remaining+1))
		_ = reader.Close()
		readBytes += counter.n
		if counter.n > remaining {
			return nil, fail(413, "base image filesystem exceeds the %d byte diff limit", maxContainerDiffBytes)
		}
		if readErr != nil {
			return nil, fail(502, "read base image layer %d for %s: %v", index, image.ID, readErr)
		}
		if err := applyDiffLayer(filesystem, entries, whiteouts); err != nil {
			return nil, fail(413, "%v", err)
		}
	}
	return filesystem, nil
}

func diffPlatform(c ContainerRecord, image ImageRecord) Platform {
	if platform := containerPlatform(c); !platform.IsZero() {
		return platform
	}
	return imagePlatform(image)
}

type countingReader struct {
	reader io.Reader
	n      int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.n += int64(n)
	return n, err
}

var errDiffByteLimit = errors.New("container diff byte limit exceeded")

// diffByteLimitReader stops the tar stream once it exceeds the byte cap.
// The live rootfs is metadata-only for the diff, but a malicious or broken
// tar could still stream unbounded content that tar.Reader would discard.
type diffByteLimitReader struct {
	reader io.Reader
	n      int64
	limit  int64
}

func (r *diffByteLimitReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.n += int64(n)
	if r.n > r.limit {
		return n, errDiffByteLimit
	}
	return n, err
}

// liveDiffEntries streams metadata for the live container rootfs from the
// owned Pod. The command is exactly the export command, so hidden mounts,
// kubelet-generated files, and dink's gate volume are excluded on both sides
// of the comparison.
func (e *Engine) liveDiffEntries(ctx context.Context, pod *core.Pod, c ContainerRecord) (map[string]*diffEntry, error) {
	command := exportTarCommand(exportExcludeMembers(c))
	streamCtx, cancel := e.streamingContext(ctx)
	reader, result, _ := e.startArchiveTar(streamCtx, pod, c, command)

	entries := map[string]*diffEntry{}
	var parseErr error
	tr := tar.NewReader(&diffByteLimitReader{reader: reader, limit: maxContainerDiffBytes})
	for {
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			parseErr = err
			break
		}
		name, ok := normalizeDiffPath(header.Name)
		if !ok || diffWhiteoutMeta(name) {
			continue
		}
		entries[name] = diffEntryFromTarHeader(header)
		if len(entries) > maxContainerDiffEntries {
			parseErr = fmt.Errorf("container filesystem exceeds the %d entry diff limit", maxContainerDiffEntries)
			break
		}
	}
	cancel()
	_ = reader.Close()
	execResult := <-result
	if errors.Is(parseErr, errDiffByteLimit) {
		return nil, fail(413, "container filesystem exceeds the %d byte diff limit", maxContainerDiffBytes)
	}
	if parseErr != nil && strings.Contains(parseErr.Error(), "diff limit") {
		return nil, fail(413, "%v", parseErr)
	}
	if failure := archiveExecFailure(execResult, nil); failure != nil {
		return nil, failure
	}
	if parseErr != nil {
		return nil, fail(400, "read container filesystem tar for diff: %v", parseErr)
	}
	return entries, nil
}

// diffExcludedPaths converts the export exclusions into absolute paths.
func diffExcludedPaths(c ContainerRecord) []string {
	members := exportExcludeMembers(c)
	paths := make([]string, 0, len(members))
	for _, member := range members {
		target := strings.TrimPrefix(member, ".")
		if target == "" || target == "/" {
			continue
		}
		paths = append(paths, path.Clean(target))
	}
	return paths
}

func filterDiffExcluded(filesystem map[string]*diffEntry, excluded []string) {
	if len(excluded) == 0 {
		return
	}
	for name := range filesystem {
		if diffPathExcluded(name, excluded) {
			delete(filesystem, name)
		}
	}
}

func diffPathExcluded(name string, excluded []string) bool {
	for _, target := range excluded {
		if name == target || strings.HasPrefix(name, target+"/") {
			return true
		}
	}
	return false
}

// ensureDiffParents adds synthetic directory entries where a tar omitted a
// parent. Their metadata is marked unknown so only the type participates in
// the comparison.
func ensureDiffParents(filesystem map[string]*diffEntry) {
	for name := range filesystem {
		parent := path.Dir(name)
		for parent != "/" && parent != "." {
			if _, ok := filesystem[parent]; ok {
				break
			}
			filesystem[parent] = &diffEntry{typ: diffDirectory, unknown: true}
			parent = path.Dir(parent)
		}
	}
}

func resolveDiffHardlinks(filesystem map[string]*diffEntry) {
	for _, entry := range filesystem {
		if !entry.hardlink {
			continue
		}
		target, ok := normalizeDiffPath(entry.linkname)
		if !ok {
			continue
		}
		if resolved, ok := filesystem[target]; ok {
			entry.size = resolved.size
		}
	}
}

func sameDiffTime(a, b time.Time) bool {
	if a.Equal(b) {
		return true
	}
	// Gnu tar and some layer builders drop sub-second precision. Moby treats
	// equal seconds as the same time when either side has no nanoseconds.
	return a.Unix() == b.Unix() && (a.Nanosecond() == 0 || b.Nanosecond() == 0)
}

// diffStatDifferent mirrors Moby's archive.statDifferent.
func diffStatDifferent(a, b *diffEntry) bool {
	if a == nil || b == nil {
		return a != b
	}
	if a.unknown || b.unknown {
		return a.typ != b.typ
	}
	if a.typ != b.typ ||
		a.perm != b.perm ||
		a.uid != b.uid ||
		a.gid != b.gid ||
		a.devMajor != b.devMajor ||
		a.devMinor != b.devMinor {
		return true
	}
	return a.typ != diffDirectory && (a.size != b.size || !sameDiffTime(a.mtime, b.mtime))
}

// computeContainerDiff compares two flattened trees with the same semantics as
// Moby's ChangesDirs: every added path is reported, only the topmost missing
// path of a deleted subtree is reported, and every surviving ancestor
// directory of a change is reported as modified.
func computeContainerDiff(base, live map[string]*diffEntry) []containerChange {
	changes := map[string]int{}

	for name, liveEntry := range live {
		baseEntry, ok := base[name]
		if !ok {
			changes[name] = changeAdd
			markDiffAncestors(name, base, live, changes)
			continue
		}
		if diffStatDifferent(baseEntry, liveEntry) {
			changes[name] = changeModify
			markDiffAncestors(name, base, live, changes)
		}
	}
	for name := range base {
		if _, ok := live[name]; ok {
			continue
		}
		if !diffDeleteReported(name, live) {
			continue
		}
		changes[name] = changeDelete
		markDiffAncestors(name, base, live, changes)
	}

	result := make([]containerChange, 0, len(changes))
	for name, kind := range changes {
		result = append(result, containerChange{Path: name, Kind: kind})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Path < result[j].Path })
	return result
}

// markDiffAncestors marks surviving base directories above a change as
// modified. Added ancestors are left as added, matching Moby's added flag.
func markDiffAncestors(name string, base, live map[string]*diffEntry, changes map[string]int) {
	for parent := path.Dir(name); parent != "/" && parent != "."; parent = path.Dir(parent) {
		entry, ok := live[parent]
		if !ok {
			// The ancestor is part of a deleted subtree; its topmost delete
			// already represents the whole subtree.
			return
		}
		if entry.typ != diffDirectory {
			// Malformed live tar: a child cannot live below a non-directory.
			return
		}
		if _, ok := base[parent]; !ok {
			// This ancestor is itself an addition, so it is reported as Add
			// rather than Modify. Keep walking: a surviving ancestor above it
			// still needs the Modify.
			continue
		}
		changes[parent] = changeModify
	}
}

// diffDeleteReported reports whether a missing base path should be emitted
// directly. Moby does not descend into a deleted subtree (the topmost delete
// represents it) or into a path whose live parent is no longer a directory.
func diffDeleteReported(name string, live map[string]*diffEntry) bool {
	parent := path.Dir(name)
	if parent == "/" || parent == "." {
		return true
	}
	entry, ok := live[parent]
	return ok && entry.typ == diffDirectory
}
