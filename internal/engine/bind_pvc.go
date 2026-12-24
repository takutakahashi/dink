package engine

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
)

// bindPVCMapping is an explicit operator authorization for a writable bind.
// The daemon-local root must be the same PersistentVolumeClaim mounted into
// the daemon Pod; dink verifies the PVC by name and UID and never creates,
// mutates, adopts, or deletes it. A bind source under the root is projected as
// a PVC subPath, so the daemon and workload Pod see the same files.
type bindPVCMapping struct {
	path    string
	root    *os.Root
	pvcName string
	pvcUID  types.UID
	subPath string
}

// openBindPVCMappings parses ROOT=PVC:SUBPATH mappings, verifies that each PVC
// exists in the daemon namespace, records its UID, and pins the local root
// handle. It never labels, annotates, owner-references, or otherwise mutates
// the PVC.
func openBindPVCMappings(ctx context.Context, client kubernetes.Interface, namespace string, values []string) ([]*bindPVCMapping, error) {
	result := make([]*bindPVCMapping, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		left, right, ok := strings.Cut(value, "=")
		if !ok {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping %q must use ROOT=PVC:SUBPATH", value)
		}
		rootValue := strings.TrimSpace(left)
		pvcValue, subPathValue, ok := strings.Cut(strings.TrimSpace(right), ":")
		if !ok {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping %q must use ROOT=PVC:SUBPATH", value)
		}
		pvcName := strings.TrimSpace(pvcValue)
		if pvcName == "" {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping %q requires a PVC name", value)
		}
		if problems := validation.IsDNS1123Subdomain(pvcName); len(problems) != 0 {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping %q has an invalid PVC name: %s", value, strings.Join(problems, "; "))
		}
		subPath, err := normalizeBindPVCSubPath(subPathValue)
		if err != nil {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping %q: %w", value, err)
		}
		absolute, err := filepath.Abs(rootValue)
		if err != nil {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping root %q: %w", rootValue, err)
		}
		resolved, err := filepath.EvalSymlinks(absolute)
		if err != nil {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping root %q: %w", rootValue, err)
		}
		info, err := os.Stat(resolved)
		if err != nil {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping root %q: %w", rootValue, err)
		}
		if !info.IsDir() {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping root %q is not a directory", rootValue)
		}
		if resolved == string(filepath.Separator) {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping root / is too broad; authorize a narrower directory")
		}
		if seen[resolved] {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping root %q is configured more than once", rootValue)
		}
		pvc, err := client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, meta.GetOptions{})
		if err != nil {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping %q: cannot get operator PVC %q: %w", value, pvcName, err)
		}
		if pvc.DeletionTimestamp != nil {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping %q: operator PVC %q is being deleted", value, pvcName)
		}
		root, err := os.OpenRoot(resolved)
		if err != nil {
			closeBindPVCMappings(result)
			return nil, fmt.Errorf("bind PVC mapping root %q: %w", rootValue, err)
		}
		seen[resolved] = true
		result = append(result, &bindPVCMapping{
			path: resolved, root: root, pvcName: pvcName, pvcUID: pvc.UID, subPath: subPath,
		})
	}
	return result, nil
}

func closeBindPVCMappings(mappings []*bindPVCMapping) {
	for _, mapping := range mappings {
		_ = mapping.root.Close()
	}
}

func normalizeBindPVCSubPath(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	if filepath.IsAbs(value) || strings.HasPrefix(value, "/") {
		return "", fmt.Errorf("subPath must be relative")
	}
	if strings.ContainsAny(value, "\\\x00") {
		return "", fmt.Errorf("subPath must not contain backslashes or NUL bytes")
	}
	for _, part := range strings.Split(value, "/") {
		if part == ".." {
			return "", fmt.Errorf("subPath must not contain .. components")
		}
	}
	cleaned := path.Clean(value)
	if cleaned == "." {
		return "", fmt.Errorf("subPath must not resolve to the PVC root")
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("subPath must stay inside the PVC root")
	}
	return cleaned, nil
}

// bindPVCMappingFor selects the most specific configured root containing the
// requested absolute source. Only explicitly mapped roots can authorize a
// writable bind; an arbitrary path or a PVC name from the request is never
// accepted.
func (e *Engine) bindPVCMappingFor(source string) (*bindPVCMapping, string, error) {
	mapping, rel, ok := e.mappedBindFor(source)
	if !ok {
		return nil, "", fmt.Errorf("bind source %q is outside every daemon-authorized --bind-pvc-mapping root", source)
	}
	return mapping, rel, nil
}

// mappedBindFor reports whether the source is below an operator-mapped PVC
// root, without treating an unmapped path as an error. Read-only and writable
// binds under a mapping share the same live PVC projection; a mapped source is
// never snapshotted.
func (e *Engine) mappedBindFor(source string) (*bindPVCMapping, string, bool) {
	if !filepath.IsAbs(source) {
		return nil, "", false
	}
	clean := filepath.Clean(source)
	var best *bindPVCMapping
	for _, mapping := range e.bindPVC {
		if clean == mapping.path || strings.HasPrefix(clean, mapping.path+string(filepath.Separator)) {
			if best == nil || len(mapping.path) > len(best.path) {
				best = mapping
			}
		}
	}
	if best == nil {
		return nil, "", false
	}
	rel, err := filepath.Rel(best.path, clean)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, "", false
	}
	return best, rel, true
}

func (e *Engine) verifyBindPVCMapping(ctx context.Context, mapping *bindPVCMapping) error {
	pvc, err := e.client.CoreV1().PersistentVolumeClaims(e.namespace).Get(ctx, mapping.pvcName, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fail(409, "operator PVC %q for this writable bind no longer exists; refusing to materialize the workload", mapping.pvcName)
	}
	if err != nil {
		return err
	}
	if pvc.UID != mapping.pvcUID {
		return fail(409, "operator PVC %q identity changed (expected UID %s, got %s); refusing to mount it", mapping.pvcName, mapping.pvcUID, pvc.UID)
	}
	if pvc.DeletionTimestamp != nil {
		return fail(409, "operator PVC %q is being deleted; refusing to mount it", mapping.pvcName)
	}
	return nil
}

func (e *Engine) validateWritableBind(source, target string, readOnly bool, options *BindOptions) error {
	if source == "" || target == "" {
		return fail(400, "bind source and target are required")
	}
	if !filepath.IsAbs(source) {
		return fail(400, "bind source %q must be an absolute path", source)
	}
	if !filepath.IsAbs(target) {
		return fail(400, "bind target must be an absolute path")
	}
	if readOnly {
		return e.validateReadOnlyBind(source, target, readOnly, options)
	}
	if options != nil {
		if options.Propagation != "" && options.Propagation != "rprivate" {
			return fail(400, "bind propagation is not supported for an operator-mapped writable bind")
		}
		if options.NonRecursive || options.CreateMountpoint || options.ReadOnlyNonRecursive || options.ReadOnlyForceRecursive {
			return fail(400, "bind options are not supported for an operator-mapped writable bind")
		}
	}
	if len(e.bindPVC) == 0 {
		return fail(400, "writable host bind mounts require an explicit daemon --bind-pvc-mapping ROOT=PVC:SUBPATH; plain bind sources remain read-only snapshots")
	}
	if _, _, err := e.bindPVCMappingFor(source); err != nil {
		return fail(400, "%v", err)
	}
	return nil
}

func (e *Engine) validateBindMount(source, target string, readOnly bool, options *BindOptions) error {
	if readOnly {
		return e.validateReadOnlyBind(source, target, readOnly, options)
	}
	return e.validateWritableBind(source, target, readOnly, options)
}

// projectMappedBind verifies the operator PVC by name and UID and projects the
// requested source as a PVC subPath. The same live projection is used for
// read-only and read/write mappings; the access mode only changes the
// readOnly flags on the mount and claim. It does not copy files.
func (e *Engine) projectMappedBind(ctx context.Context, source, target string, readOnly bool, options *BindOptions) (core.VolumeMount, core.VolumeSource, error) {
	if err := e.validateWritableBind(source, target, readOnly, options); err != nil {
		return core.VolumeMount{}, core.VolumeSource{}, err
	}
	mapping, rel, err := e.bindPVCMappingFor(source)
	if err != nil {
		return core.VolumeMount{}, core.VolumeSource{}, fail(400, "%v", err)
	}
	if err := e.verifyBindPVCMapping(ctx, mapping); err != nil {
		return core.VolumeMount{}, core.VolumeSource{}, err
	}
	if err := rejectBindSymlinkPath(mapping.root, rel); err != nil {
		if os.IsNotExist(err) {
			return core.VolumeMount{}, core.VolumeSource{}, fail(400, "bind source %q does not exist below its mapped PVC root", source)
		}
		return core.VolumeMount{}, core.VolumeSource{}, fail(400, "bind source %q: %v", source, err)
	}
	if _, err := mapping.root.Lstat(rel); err != nil {
		return core.VolumeMount{}, core.VolumeSource{}, fail(400, "bind source %q does not exist below its mapped PVC root: %v", source, err)
	}
	subPath := mapping.subPath
	if rel != "." {
		relSlash := filepath.ToSlash(rel)
		if subPath == "" {
			subPath = relSlash
		} else {
			subPath = path.Join(subPath, relSlash)
		}
	}
	mount := core.VolumeMount{MountPath: target, ReadOnly: readOnly, SubPath: subPath}
	sourceVolume := core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{
		ClaimName: mapping.pvcName, ReadOnly: readOnly,
	}}
	return mount, sourceVolume, nil
}

// projectWritableBind verifies the operator PVC by name and UID and projects
// the requested source as a read/write PVC subPath. It does not copy files.
func (e *Engine) projectWritableBind(ctx context.Context, source, target string, readOnly bool, options *BindOptions) (core.VolumeMount, core.VolumeSource, error) {
	return e.projectMappedBind(ctx, source, target, readOnly, options)
}
