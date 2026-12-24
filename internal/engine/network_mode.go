package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	gateContainer        = "dink-gate"
	gateStageContainer   = "dink-shim-stage"
	gateHelperName       = "dink-shared-net"
	gateVolumeMountPath  = "/dink/gate-volume"
	gateToolsPath        = "/dink/gate"
	gateMemberStatePath  = "/dink/state"
	gateReservedPathRoot = "/dink"
)

// groupShimScript is staged into the Pod's emptyDir by an init container and
// then executed by BusyBox for every shared-network member. It gives each
// member an independent process gate: the daemon opens <member>.marker to
// start the member's original argv and removes it to stop only that member.
// The shim itself stays alive as the Kubernetes container's PID 1 so a member
// can be started again without recreating (and thereby killing) the owner's
// Pod. Natural exits are recorded in <member>.exit for docker inspect/wait.
//
// The script deliberately uses only shell built-ins plus /proc; joiner images
// may be FROM scratch, so it must never depend on the joiner image's shell or
// coreutils. The static BusyBox binary is provided by the init container.
const groupShimScript = `#!/bin/sh
base="$1"
marker="$base.marker"
bb="$2"
shift 2
while true; do
  while [ ! -e "$marker" ]; do
    "$bb" sleep 1
  done
  "$bb" rm -f "$base.ready" "$base.exit" "$base.pid"
  "$@" &
  pid=$!
  echo "$pid" > "$base.pid"
  : > "$base.ready"
  while true; do
    if [ ! -e "$marker" ]; then
      if [ -e "$base.kill" ]; then
        kill -KILL "$pid" 2>/dev/null
      else
        kill -TERM "$pid" 2>/dev/null
        n=0
        while [ "$n" -lt 10 ]; do
          state=""
          if [ -r "/proc/$pid/stat" ]; then
            read -r stat < "/proc/$pid/stat" || stat=""
            rest=${stat##*) }
            state=${rest%% *}
          fi
          if [ -z "$state" ] || [ "$state" = "Z" ]; then
            break
          fi
          "$bb" sleep 1
          n=$((n + 1))
        done
        kill -KILL "$pid" 2>/dev/null
      fi
      wait "$pid" 2>/dev/null
      code=$?
      echo "$code" > "$base.exit"
      "$bb" rm -f "$base.kill" "$marker" "$base.ready" "$base.pid"
      break
    fi
    state=""
    if [ -r "/proc/$pid/stat" ]; then
      read -r stat < "/proc/$pid/stat" || stat=""
      rest=${stat##*) }
      state=${rest%% *}
    fi
    if [ -z "$state" ] || [ "$state" = "Z" ]; then
      wait "$pid" 2>/dev/null
      code=$?
      echo "$code" > "$base.exit"
      "$bb" rm -f "$marker" "$base.ready" "$base.pid"
      break
    fi
    "$bb" sleep 1
  done
done
`

// gateAdminBase is the helper container's writable per-member state base.
// The member sees the same directory through a subPath mount at
// gateMemberStatePath, so the shim can update its own state while staged
// tools remain read-only.
func gateAdminBase(member string) string {
	return gateVolumeMountPath + "/state/" + member + "/gate"
}

func gateMemberBase() string { return gateMemberStatePath + "/gate" }

func gateReservedTarget(target string) bool {
	return target == gateReservedPathRoot || strings.HasPrefix(target, gateReservedPathRoot+"/")
}

func podContainerStatus(pod *core.Pod, name string) *core.ContainerStatus {
	if pod == nil {
		return nil
	}
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

func podHasContainer(pod *core.Pod, name string) bool {
	if pod == nil {
		return false
	}
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return true
		}
	}
	return false
}

func restrictedHelperSecurity() *core.SecurityContext {
	disabled, enabled := false, true
	return &core.SecurityContext{
		AllowPrivilegeEscalation: &disabled, Privileged: &disabled, ReadOnlyRootFilesystem: &enabled,
		Capabilities: &core.Capabilities{Drop: []core.Capability{"ALL"}},
	}
}

// podSpecGroup renders the owner Pod plus any shared-network members. Keeping
// the single-container podSpec as the base preserves the existing behavior for
// ordinary containers and for create-time validation.
func (e *Engine) podSpecGroup(ctx context.Context, c ContainerRecord, joiners []ContainerRecord, materialize bool) (*core.Pod, error) {
	pod, err := e.podSpec(ctx, c, materialize)
	if err != nil || len(joiners) == 0 {
		return pod, err
	}
	if err := e.attachGroupMembers(ctx, pod, c, joiners, materialize); err != nil {
		return nil, err
	}
	return pod, nil
}

func containerSecurityContext(cfg ContainerConfig) (*core.SecurityContext, error) {
	h := cfg.HostConfig
	disabled := false
	security := &core.SecurityContext{
		AllowPrivilegeEscalation: &disabled, Privileged: &disabled, ReadOnlyRootFilesystem: &h.ReadonlyRootfs,
		Capabilities: &core.Capabilities{Drop: []core.Capability{"ALL"}, Add: []core.Capability{"NET_BIND_SERVICE"}},
	}
	if cfg.User != "" {
		uid, gid, _ := strings.Cut(cfg.User, ":")
		value, err := strconv.ParseInt(uid, 10, 64)
		if err != nil || value < 0 {
			return nil, fail(400, "container user must be a numeric UID")
		}
		security.RunAsUser = &value
		if gid != "" {
			value, err := strconv.ParseInt(gid, 10, 64)
			if err != nil || value < 0 {
				return nil, fail(400, "container group must be a numeric GID")
			}
			security.RunAsGroup = &value
		}
	}
	if len(h.CapDrop) > 0 {
		security.Capabilities.Drop = uniqueCapabilities(append(security.Capabilities.Drop, capabilityList(h.CapDrop)...))
	}
	return security, nil
}

func containerPorts(cfg ContainerConfig, includeBindings bool) ([]core.ContainerPort, error) {
	result := []core.ContainerPort{}
	appendPort := func(port int, protocol core.Protocol) {
		for _, existing := range result {
			if int(existing.ContainerPort) == port && existing.Protocol == protocol {
				return
			}
		}
		result = append(result, core.ContainerPort{ContainerPort: int32(port), Protocol: protocol})
	}
	for _, target := range sortedKeys(cfg.ExposedPorts) {
		port, protocol, err := parsePortSpec(target)
		if err != nil {
			return nil, err
		}
		appendPort(port, protocol)
	}
	if includeBindings {
		for port, bindings := range cfg.HostConfig.PortBindings {
			number, protocol, err := parsePortSpec(port)
			if err != nil {
				return nil, err
			}
			for range bindings {
				appendPort(number, protocol)
			}
		}
	}
	return result, nil
}

func containerProbe(cfg ContainerConfig) (*core.Probe, error) {
	check := cfg.Healthcheck
	if check == nil || len(check.Test) == 0 || check.Test[0] == "NONE" {
		return nil, nil
	}
	command := append([]string{}, check.Test[1:]...)
	switch check.Test[0] {
	case "CMD-SHELL":
		command = []string{"/bin/sh", "-c", strings.Join(command, " ")}
	case "CMD":
	default:
		return nil, fail(400, "unknown healthcheck type: %s", check.Test[0])
	}
	return &core.Probe{
		ProbeHandler:  core.ProbeHandler{Exec: &core.ExecAction{Command: command}},
		PeriodSeconds: seconds(check.Interval, 30), TimeoutSeconds: seconds(check.Timeout, 30),
		InitialDelaySeconds: seconds(check.StartPeriod, 0), FailureThreshold: int32(max(check.Retries, 3)),
	}, nil
}

func (e *Engine) groupStageScript(members, started []string) string {
	var script strings.Builder
	script.WriteString("set -eu\n")
	script.WriteString("mkdir -p " + gateVolumeMountPath + "/tools\n")
	script.WriteString("chmod 0755 " + gateVolumeMountPath + "/tools\n")
	script.WriteString("cp /bin/busybox " + gateVolumeMountPath + "/tools/busybox\n")
	script.WriteString("chmod 0755 " + gateVolumeMountPath + "/tools/busybox\n")
	script.WriteString("cat > " + gateVolumeMountPath + "/tools/shim.sh <<'DINK_SHIM_EOF'\n")
	script.WriteString(groupShimScript)
	script.WriteString("DINK_SHIM_EOF\n")
	script.WriteString("chmod 0755 " + gateVolumeMountPath + "/tools/shim.sh\n")
	for _, member := range members {
		dir := gateVolumeMountPath + "/state/" + member
		script.WriteString("mkdir -p '" + dir + "'\n")
		script.WriteString("chmod 0777 '" + dir + "'\n")
	}
	for _, member := range started {
		script.WriteString(": > '" + gateAdminBase(member) + ".marker'\n")
	}
	return script.String()
}

// attachGroupMembers extends the owner's Pod with a static BusyBox shim and
// one gated container per member. Kubernetes only supports immutable container
// membership, so callers must have rejected dynamic joins already.
func (e *Engine) attachGroupMembers(ctx context.Context, pod *core.Pod, owner ContainerRecord, joiners []ContainerRecord, materialize bool) error {
	names := map[string]bool{workloadContainer: true, gateContainer: true, gateStageContainer: true}
	memberNames := []string{}
	started := []string{}
	for _, joiner := range joiners {
		name := joiner.kubeContainer()
		if name == "" || names[name] || len(names) > 60 {
			return fail(409, "invalid or duplicate shared-network member container name %q", name)
		}
		names[name] = true
		memberNames = append(memberNames, name)
		if joiner.GateStarted {
			started = append(started, name)
		}
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, core.Volume{Name: gateContainer, VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{}}})
	pod.Spec.InitContainers = append(pod.Spec.InitContainers, core.Container{
		Name: gateStageContainer, Image: e.cfg.ShimImage, ImagePullPolicy: core.PullIfNotPresent,
		Command: []string{"/bin/sh", "-c"}, Args: []string{e.groupStageScript(memberNames, started)},
		SecurityContext: restrictedHelperSecurity(),
		VolumeMounts:    []core.VolumeMount{{Name: gateContainer, MountPath: gateVolumeMountPath}},
	})
	pod.Spec.Containers = append(pod.Spec.Containers, core.Container{
		Name: gateContainer, Image: e.cfg.ShimImage, ImagePullPolicy: core.PullIfNotPresent,
		Command:         []string{"/bin/sh", "-c", "exec sleep 2147483647"},
		SecurityContext: restrictedHelperSecurity(),
		Resources: core.ResourceRequirements{
			Requests: core.ResourceList{core.ResourceCPU: resource.MustParse("5m"), core.ResourceMemory: resource.MustParse("8Mi")},
			Limits:   core.ResourceList{core.ResourceMemory: resource.MustParse("32Mi")},
		},
		VolumeMounts: []core.VolumeMount{{Name: gateContainer, MountPath: gateVolumeMountPath}},
	})
	for _, joiner := range joiners {
		container, err := e.groupMemberContainer(ctx, pod, joiner, materialize)
		if err != nil {
			return err
		}
		pod.Spec.Containers = append(pod.Spec.Containers, container)
	}
	return nil
}

func (e *Engine) groupMemberContainer(ctx context.Context, pod *core.Pod, member ContainerRecord, materialize bool) (core.Container, error) {
	cfg := member.Config
	security, err := containerSecurityContext(cfg)
	if err != nil {
		return core.Container{}, err
	}
	imageRef := member.ImageRef
	if imageRef == "" {
		imageRef = cfg.Image
	}
	argv := append(append([]string{}, member.Command...), member.Args...)
	if len(argv) == 0 {
		return core.Container{}, fail(400, "shared-network member %s has no command", member.Name)
	}
	container := core.Container{
		Name: member.kubeContainer(), Image: imageRef, ImagePullPolicy: core.PullIfNotPresent,
		Command: []string{gateToolsPath + "/busybox", "sh", gateToolsPath + "/shim.sh", gateMemberBase(), gateToolsPath + "/busybox"},
		Args:    escapeExpansion(argv), WorkingDir: cfg.WorkingDir,
		SecurityContext: security, Env: podEnv(cfg.Env),
	}
	resources, err := containerResourcesFromHostConfig(cfg.HostConfig)
	if err != nil {
		return core.Container{}, err
	}
	container.Resources = resources
	ports, err := containerPorts(cfg, false)
	if err != nil {
		return core.Container{}, err
	}
	container.Ports = ports
	probe, err := containerProbe(cfg)
	if err != nil {
		return core.Container{}, err
	}
	container.ReadinessProbe = probe
	if err := e.attachMounts(ctx, &container, &pod.Spec, cfg.HostConfig, member.ID, materialize); err != nil {
		return core.Container{}, err
	}
	for _, mount := range container.VolumeMounts {
		if gateReservedTarget(mount.MountPath) {
			return core.Container{}, fail(400, "mount target %s is reserved for dink shared-network gating", mount.MountPath)
		}
	}
	container.VolumeMounts = append(container.VolumeMounts,
		core.VolumeMount{Name: gateContainer, MountPath: gateToolsPath, SubPath: "tools", ReadOnly: true},
		core.VolumeMount{Name: gateContainer, MountPath: gateMemberStatePath, SubPath: "state/" + member.kubeContainer()},
	)
	return container, nil
}

func (e *Engine) gateExec(ctx context.Context, pod *core.Pod, script string) (string, int, error) {
	var stdout, stderr bytes.Buffer
	code, err := e.runtime.Exec(ctx, ExecRequest{
		Namespace: e.namespace, Pod: pod.Name, PodUID: pod.UID, Container: gateContainer,
		Command: []string{"/bin/sh", "-c", script}, Stdout: &stdout, Stderr: &stderr,
	})
	if err != nil {
		return "", code, err
	}
	return stdout.String(), code, nil
}

func (e *Engine) openGroupGate(ctx context.Context, pod *core.Pod, member string) error {
	base := gateAdminBase(member)
	script := fmt.Sprintf("rm -f '%s.exit' '%s.ready' '%s.kill'; : > '%s.marker'", base, base, base, base)
	_, code, err := e.gateExec(ctx, pod, script)
	if err != nil {
		return err
	}
	if code != 0 {
		return fail(500, "shared-network gate helper failed to open the member gate (exit %d)", code)
	}
	return nil
}

func (e *Engine) closeGroupGate(ctx context.Context, pod *core.Pod, member string, force bool) error {
	base := gateAdminBase(member)
	script := fmt.Sprintf("rm -f '%s.marker'", base)
	if force {
		script += fmt.Sprintf("; : > '%s.kill'", base)
	}
	_, code, err := e.gateExec(ctx, pod, script)
	if err != nil {
		return err
	}
	if code != 0 {
		return fail(500, "shared-network gate helper failed to close the member gate (exit %d)", code)
	}
	return nil
}

// groupGateState returns one of ready, starting, exit, stopped. The exit
// variant carries the member process exit code.
func (e *Engine) groupGateState(ctx context.Context, pod *core.Pod, member string) (string, int, bool) {
	base := gateAdminBase(member)
	script := fmt.Sprintf(`d='%s'
if [ -e "$d.exit" ]; then
  printf 'exit '
  cat "$d.exit"
elif [ -e "$d.ready" ]; then
  echo ready
elif [ -e "$d.marker" ]; then
  echo starting
else
  echo stopped
fi`, base)
	out, code, err := e.gateExec(ctx, pod, script)
	if err != nil || code != 0 {
		return "", 0, false
	}
	out = strings.TrimSpace(out)
	if strings.HasPrefix(out, "exit ") {
		value, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(out, "exit ")))
		if err != nil {
			return "", 0, false
		}
		return "exit", value, true
	}
	return out, 0, true
}

func createdState() ContainerState {
	return ContainerState{Status: "created", StartedAt: "0001-01-01T00:00:00Z", FinishedAt: "0001-01-01T00:00:00Z"}
}

func (e *Engine) groupMemberState(ctx context.Context, c ContainerRecord, pod *core.Pod) ContainerState {
	state := createdState()
	if pod == nil {
		if c.Stopped != nil {
			copy := *c.Stopped
			return copy
		}
		return state
	}
	if c.Config.Healthcheck != nil && len(c.Config.Healthcheck.Test) > 0 && c.Config.Healthcheck.Test[0] != "NONE" {
		state.Health = &HealthState{Status: "starting"}
	}
	status := podContainerStatus(pod, c.kubeContainer())
	if status == nil {
		return state
	}
	switch {
	case status.State.Terminated != nil:
		terminated := status.State.Terminated
		state.Status, state.ExitCode = "exited", terminated.ExitCode
		state.OOMKilled = terminated.Reason == "OOMKilled"
		if !terminated.StartedAt.IsZero() {
			state.StartedAt = terminated.StartedAt.UTC().Format(time.RFC3339Nano)
		}
		if !terminated.FinishedAt.IsZero() {
			state.FinishedAt = terminated.FinishedAt.UTC().Format(time.RFC3339Nano)
		}
		return state
	case status.State.Waiting != nil:
		state.Error = status.State.Waiting.Message
		if status.State.Waiting.Reason == "CrashLoopBackOff" {
			state.Status, state.Restarting = "restarting", true
		}
		return state
	}
	gate, exitCode, ok := e.groupGateState(ctx, pod, c.kubeContainer())
	if !ok {
		if c.Stopped != nil {
			copy := *c.Stopped
			return copy
		}
		return state
	}
	switch gate {
	case "ready":
		state.Status, state.Running = "running", true
		if status.State.Running != nil && !status.State.Running.StartedAt.IsZero() {
			state.StartedAt = status.State.Running.StartedAt.UTC().Format(time.RFC3339Nano)
		}
		if state.Health != nil {
			if status.Ready {
				state.Health.Status = "healthy"
			} else {
				state.Health.Status = "unhealthy"
			}
		}
	case "exit":
		state.Status, state.ExitCode = "exited", int32(exitCode)
		state.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	default:
		if c.Stopped != nil {
			copy := *c.Stopped
			return copy
		}
	}
	return state
}

// liveGroupPod resolves the owner's current Pod generation. Every gate
// operation carries this exact UID, and KubeRuntime revalidates ownership and
// UID before executing anything. This prevents a stale member record from
// acting on a same-named Pod created after the previous generation vanished.
func (e *Engine) liveGroupPod(ctx context.Context, c ContainerRecord, requireOwnerRunning bool) (ContainerRecord, *core.Pod, error) {
	_, owner, err := e.findContainer(ctx, c.groupOwner())
	if err != nil {
		return ContainerRecord{}, nil, fail(409, "shared network owner %s is no longer available", c.groupOwner())
	}
	pod, err := e.pod(ctx, owner.ID)
	if err != nil {
		return ContainerRecord{}, nil, err
	}
	if pod == nil {
		return ContainerRecord{}, nil, fail(409, "shared network owner %s has no live Kubernetes Pod", owner.Name)
	}
	if pod.UID == "" {
		return ContainerRecord{}, nil, fail(409, "shared network owner %s has no stable Kubernetes UID", owner.Name)
	}
	if !podHasContainer(pod, c.kubeContainer()) {
		return ContainerRecord{}, nil, fail(409, "shared network member %s is not part of the owner's current Pod generation", c.Name)
	}
	if requireOwnerRunning && !e.stateFor(ctx, owner, pod).Running {
		return ContainerRecord{}, nil, fail(409, "cannot start %s: shared network owner %s is not running", c.Name, owner.Name)
	}
	return owner, pod, nil
}

func (e *Engine) startGroupMember(ctx context.Context, record *core.ConfigMap, c ContainerRecord) error {
	owner, pod, err := e.liveGroupPod(ctx, c, true)
	if err != nil {
		return err
	}
	state := e.stateFor(ctx, c, pod)
	if state.Running {
		return fail(304, "container is already started")
	}
	if gate, _, ok := e.groupGateState(ctx, pod, c.kubeContainer()); ok && gate == "starting" {
		return fail(409, "shared-network member %s is already starting", c.Name)
	}
	c.Networks = append([]networkAttachment{}, owner.Networks...)
	c.DNSZoneID, c.DNSAddress = owner.DNSZoneID, owner.DNSAddress
	if err := e.openGroupGate(ctx, pod, c.kubeContainer()); err != nil {
		return err
	}
	gate, exitCode, err := e.waitGroupMember(ctx, pod, c.kubeContainer())
	if err != nil {
		_ = e.closeGroupGate(context.WithoutCancel(ctx), pod, c.kubeContainer(), true)
		return err
	}
	if gate == "ready" {
		c.GateStarted, c.Stopped = true, nil
	} else {
		c.GateStarted = false
		c.Stopped = &ContainerState{
			Status: "exited", ExitCode: int32(exitCode), FinishedAt: time.Now().UTC().Format(time.RFC3339Nano),
		}
	}
	c.StartGeneration++
	if err := e.updateRecord(ctx, record, c); err != nil {
		_ = e.closeGroupGate(context.WithoutCancel(ctx), pod, c.kubeContainer(), true)
		return err
	}
	e.emitContainer("start", c, nil)
	if c.AutoRemove {
		go e.autoRemove(pod, c.ID, c.StartGeneration, c.kubeContainer())
	}
	return nil
}

func (e *Engine) waitGroupMember(ctx context.Context, pod *core.Pod, member string) (string, int, error) {
	timeout := time.NewTimer(30 * time.Second)
	defer timeout.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		gate, exitCode, ok := e.groupGateState(ctx, pod, member)
		if ok && (gate == "ready" || gate == "exit") {
			return gate, exitCode, nil
		}
		select {
		case <-ctx.Done():
			return "", 0, ctx.Err()
		case <-timeout.C:
			return "", 0, fail(504, "timed out waiting for shared-network member %s to acknowledge process start", member)
		case <-ticker.C:
		}
	}
}

func (e *Engine) stopGroupMember(ctx context.Context, record *core.ConfigMap, c ContainerRecord, grace *int64) error {
	_, pod, err := e.liveGroupPod(ctx, c, false)
	if err != nil {
		return err
	}
	state := e.stateFor(ctx, c, pod)
	if !state.Running {
		return fail(304, "container is not running")
	}
	force := grace != nil && *grace == 0
	if err := e.closeGroupGate(ctx, pod, c.kubeContainer(), force); err != nil {
		return err
	}
	code := 137
	timeout := time.NewTimer(15 * time.Second)
	defer timeout.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
wait:
	for {
		gate, exitCode, ok := e.groupGateState(ctx, pod, c.kubeContainer())
		if ok && gate == "exit" {
			code = exitCode
			break wait
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			return fail(504, "timed out stopping shared-network member %s", c.Name)
		case <-ticker.C:
		}
	}
	c.GateStarted = false
	c.Stopped = &ContainerState{
		Status: "exited", ExitCode: int32(code), FinishedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	c.LogTail, c.LogTruncated, c.LogCaptured = e.captureRetainedLogTail(ctx, pod, c)
	if err := e.updateRecord(ctx, record, c); err != nil {
		return err
	}
	e.emitContainer("stop", c, nil)
	return nil
}

// markGroupJoinersStopped records that deleting the owner's Pod also ended
// every peer sharing its network namespace. It does not delete peer records:
// Docker keeps peer container records until they are explicitly removed.
func (e *Engine) markGroupJoinersStopped(ctx context.Context, ownerID string, exitCode int32) {
	records, err := e.records(ctx, "container")
	if err != nil {
		e.logf("list shared-network members for %s: %v", ownerID, err)
		return
	}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		if c.PodGroupOwnerID != ownerID {
			continue
		}
		c.GateStarted = false
		c.Stopped = &ContainerState{
			Status: "exited", ExitCode: exitCode, FinishedAt: time.Now().UTC().Format(time.RFC3339Nano),
		}
		if err := e.updateRecord(ctx, &records[i], c); err != nil {
			e.logf("mark shared-network member %s stopped: %v", c.Name, err)
		}
	}
}

func (e *Engine) groupJoiners(ctx context.Context, ownerID string) ([]ContainerRecord, error) {
	records, err := e.records(ctx, "container")
	if err != nil {
		return nil, err
	}
	result := []ContainerRecord{}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		if c.PodGroupOwnerID == ownerID {
			result = append(result, c)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Created.Equal(result[j].Created) {
			return result[i].ID < result[j].ID
		}
		return result[i].Created.Before(result[j].Created)
	})
	return result, nil
}

// resolveSharedNetworkOwner resolves container:<id> and service:<name> to the
// ultimate owner. Kubernetes container membership is immutable, so a member
// may only join before the owner Pod is materialized.
func (e *Engine) resolveSharedNetworkOwner(ctx context.Context, cfg *ContainerConfig) (ContainerRecord, error) {
	mode := cfg.HostConfig.NetworkMode
	var owner ContainerRecord
	switch {
	case strings.HasPrefix(mode, "container:"):
		ref := strings.TrimSpace(strings.TrimPrefix(mode, "container:"))
		_, c, err := e.findContainer(ctx, ref)
		if err != nil {
			return ContainerRecord{}, err
		}
		owner = c
	case strings.HasPrefix(mode, "service:"):
		name := strings.TrimSpace(strings.TrimPrefix(mode, "service:"))
		project := cfg.Labels["com.docker.compose.project"]
		records, err := e.records(ctx, "container")
		if err != nil {
			return ContainerRecord{}, err
		}
		matches := []ContainerRecord{}
		for i := range records {
			var c ContainerRecord
			if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
				continue
			}
			labels := c.Config.Labels
			if labels["com.docker.compose.service"] != name || labels["com.docker.compose.oneoff"] == "True" {
				continue
			}
			if project != "" && labels["com.docker.compose.project"] != project {
				continue
			}
			matches = append(matches, c)
		}
		if len(matches) == 0 {
			return ContainerRecord{}, fail(404, "No such Compose service: %s", name)
		}
		if len(matches) > 1 {
			return ContainerRecord{}, fail(409, "network_mode service:%s is ambiguous: %d matching containers", name, len(matches))
		}
		owner = matches[0]
	default:
		return ContainerRecord{}, fail(400, "unsupported network_mode: %s", mode)
	}
	seen := map[string]bool{}
	for owner.PodGroupOwnerID != "" {
		if seen[owner.ID] {
			return ContainerRecord{}, fail(409, "shared-network owner chain contains a cycle")
		}
		seen[owner.ID] = true
		_, next, err := e.findContainer(ctx, owner.PodGroupOwnerID)
		if err != nil {
			return ContainerRecord{}, fail(409, "shared network owner %s is no longer available", owner.PodGroupOwnerID)
		}
		owner = next
	}
	pod, err := e.pod(ctx, owner.ID)
	if err != nil {
		return ContainerRecord{}, err
	}
	if pod != nil {
		return ContainerRecord{}, fail(409, "cannot join shared network owner %s: its Kubernetes Pod already exists; dynamic joins are not supported, so create all network_mode members before starting the owner", owner.Name)
	}
	return owner, nil
}
