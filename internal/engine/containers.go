package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const workloadContainer = "workload"

// autoRemoveAttachDrain bounds how long --rm waits for an attach request that
// was accepted before the workload exited. Docker clients need the log stream
// to flush before the Pod is deleted, but an abandoned streaming connection
// must not keep the Pod alive indefinitely.
const autoRemoveAttachDrain = 10 * time.Second

type imageRuntimeConfig struct {
	Entrypoint []string          `json:"Entrypoint"`
	Cmd        []string          `json:"Cmd"`
	Env        []string          `json:"Env"`
	WorkingDir string            `json:"WorkingDir"`
	User       string            `json:"User"`
	Labels     map[string]string `json:"Labels"`
	StopSignal string            `json:"StopSignal"`
}

func (e *Engine) findContainer(ctx context.Context, ref string) (*core.ConfigMap, ContainerRecord, error) {
	records, err := e.records(ctx, "container")
	if err != nil {
		return nil, ContainerRecord{}, err
	}
	ref = strings.TrimPrefix(ref, "/")
	var match *core.ConfigMap
	var result ContainerRecord
	for i := range records {
		record := &records[i]
		var container ContainerRecord
		if err := json.Unmarshal([]byte(record.Data["record"]), &container); err != nil {
			return nil, ContainerRecord{}, fmt.Errorf("decode container record %s: %w", record.Name, err)
		}
		if container.ID == ref || container.Name == ref {
			return record, container, nil
		}
		if ref != "" && strings.HasPrefix(container.ID, ref) {
			if match != nil {
				return nil, ContainerRecord{}, fail(409, "ambiguous container prefix: %s", ref)
			}
			match, result = record, container
		}
	}
	if match == nil {
		return nil, ContainerRecord{}, fail(404, "No such container: %s", ref)
	}
	return match, result, nil
}

// findContainerRecordByObjectName avoids a selector List on every wait poll.
// The ConfigMap object name is stable across container rename; a recreated
// container with the same name can reuse it, so the decoded ID must still
// match the container accepted by the wait request.
func (e *Engine) findContainerRecordByObjectName(ctx context.Context, name, expectedID string) (*core.ConfigMap, ContainerRecord, error) {
	record, err := e.client.CoreV1().ConfigMaps(e.namespace).Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, ContainerRecord{}, fail(404, "No such container: %s", expectedID)
	}
	if err != nil {
		return nil, ContainerRecord{}, err
	}
	if !e.owns(record, "container") {
		return nil, ContainerRecord{}, fail(409, "Kubernetes object %s is not owned by this dink instance", record.Name)
	}
	var container ContainerRecord
	if err := json.Unmarshal([]byte(record.Data["record"]), &container); err != nil {
		return nil, ContainerRecord{}, fmt.Errorf("decode container record %s: %w", record.Name, err)
	}
	if container.ID != expectedID {
		return nil, ContainerRecord{}, fail(404, "No such container: %s", expectedID)
	}
	return record, container, nil
}

func (e *Engine) pod(ctx context.Context, id string) (*core.Pod, error) {
	name, err := e.podName(ctx, id)
	if err != nil {
		return nil, err
	}
	pod, err := e.client.CoreV1().Pods(e.namespace).Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !e.owns(pod, "pod") || pod.Labels[containerLabel] != shortID(id) {
		return nil, fail(409, "pod name is occupied by an object not owned by this dink instance")
	}
	return pod, nil
}

// podFor returns the Pod that backs a container. Shared-network members use
// the owner's Pod; all other containers use their own.
func (e *Engine) podFor(ctx context.Context, c ContainerRecord) (*core.Pod, error) {
	return e.pod(ctx, c.groupOwner())
}

func (e *Engine) stateFor(ctx context.Context, c ContainerRecord, p *core.Pod) ContainerState {
	if c.PodGroupOwnerID != "" {
		return e.groupMemberState(ctx, c, p)
	}
	state := createdState()
	if p == nil {
		if c.Stopped != nil {
			copy := *c.Stopped
			return copy
		}
		return state
	}
	if c.Config.Healthcheck != nil && len(c.Config.Healthcheck.Test) > 0 && c.Config.Healthcheck.Test[0] != "NONE" {
		state.Health = &HealthState{Status: "starting"}
	}
	for _, status := range p.Status.ContainerStatuses {
		if status.Name != c.kubeContainer() {
			continue
		}
		switch {
		case status.State.Running != nil:
			state.Status, state.Running = "running", true
			state.StartedAt = status.State.Running.StartedAt.UTC().Format(time.RFC3339Nano)
			if state.Health != nil {
				if status.Ready {
					state.Health.Status = "healthy"
				} else {
					state.Health.Status = "unhealthy"
				}
			}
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
		case status.State.Waiting != nil:
			state.Error = status.State.Waiting.Message
			if status.State.Waiting.Reason == "CrashLoopBackOff" {
				state.Status, state.Restarting = "restarting", true
			}
		}
	}
	if state.Status == "created" && (p.Status.Phase == core.PodFailed || p.Status.Phase == core.PodSucceeded) {
		state.Status = "exited"
		state.Error = p.Status.Message
		if p.Status.Phase == core.PodFailed && state.ExitCode == 0 {
			state.ExitCode = 1
		}
	}
	state.Paused = state.Running && c.Paused
	if state.Paused {
		// Docker keeps Running and Paused both true but reports the container
		// state as "paused" once the freezer has stopped it.
		state.Status = "paused"
	}
	return state
}

func (e *Engine) createContainer(w http.ResponseWriter, r *http.Request) error {
	var cfg ContainerConfig
	if err := decode(w, r, &cfg); err != nil {
		return err
	}
	name := r.URL.Query().Get("name")
	id := newID()
	if name == "" {
		name = id[:12]
	}
	if len(validation.IsDNS1123Label(name)) != 0 || cfg.Image == "" {
		return fail(400, "a DNS-label container name and image are required")
	}
	if err := e.validateContainerConfig(r.Context(), &cfg); err != nil {
		return err
	}
	platform, err := parsePlatformQuery(r.URL.Query().Get("platform"))
	if err != nil {
		return err
	}
	image, err := e.findImagePlatform(r.Context(), cfg.Image, platform)
	if err != nil {
		return err
	}
	if _, _, err := e.findContainer(r.Context(), name); err == nil {
		return fail(409, "Conflict. The container name %q is already in use", name)
	} else if statusOf(err) != 404 {
		return err
	}
	networks, err := e.resolveNetworks(r.Context(), &cfg)
	if err != nil {
		return err
	}
	command, args, err := imageCommand(image, &cfg)
	if err != nil {
		return err
	}
	record := ContainerRecord{
		ID: id, Name: name, ImageID: image.ID, ImageRef: image.DigestRef,
		Created: time.Now().UTC(), Config: cfg, Command: command, Args: args,
		Networks: networks, AutoRemove: cfg.HostConfig.AutoRemove,
	}
	if selected := imagePlatform(image); !selected.IsZero() {
		record.Platform = selected.String()
	}
	if record.ImageRef == "" {
		record.ImageRef = image.Ref
	}
	if strings.HasPrefix(cfg.HostConfig.NetworkMode, "container:") || strings.HasPrefix(cfg.HostConfig.NetworkMode, "service:") {
		owner, err := e.resolveSharedNetworkOwner(r.Context(), &cfg)
		if err != nil {
			return err
		}
		if len(cfg.HostConfig.PortBindings) != 0 {
			return fail(400, "published ports must be configured on the shared network owner, not on a network_mode container:/service: member")
		}
		record.PodGroupOwnerID = owner.ID
		record.MemberContainer = "member-" + shortID(id)
		record.Networks = append([]networkAttachment{}, owner.Networks...)
		record.DNSZoneID, record.DNSAddress = owner.DNSZoneID, owner.DNSAddress
		if !samePlatformArchitecture(record.Platform, owner.Platform) {
			return fail(400, "network_mode member platform must match the shared-network owner")
		}
	}
	pod, err := e.podSpec(r.Context(), record, false)
	if err != nil {
		return err
	}
	record.MountSecrets = podHasMountSecrets(pod)
	if _, err := e.store(r.Context(), "container", name, record); err != nil {
		return err
	}
	e.emitContainer("create", record, nil)
	jsonResponse(w, 201, object{"Id": id, "Warnings": []string{}})
	return nil
}

func imageCommand(image ImageRecord, cfg *ContainerConfig) ([]string, []string, error) {
	var defaults imageRuntimeConfig
	if len(image.Config) > 0 {
		var envelope struct {
			Config imageRuntimeConfig `json:"config"`
		}
		if err := json.Unmarshal(image.Config, &envelope); err == nil {
			defaults = envelope.Config
		}
	}
	command := append([]string{}, defaults.Entrypoint...)
	args := append([]string{}, defaults.Cmd...)
	if cfg.Cmd != nil {
		args = append([]string{}, cfg.Cmd...)
	}
	if cfg.Entrypoint != nil {
		command = append([]string{}, cfg.Entrypoint...)
	}
	if len(command) == 1 && command[0] == "" {
		command = nil
	}
	if len(command) == 0 && len(args) == 0 {
		return nil, nil, fail(400, "no command specified in the image or request")
	}
	if len(command) == 0 {
		command, args = args[:1], args[1:]
	}
	return command, args, nil
}

func (e *Engine) validateContainerConfig(ctx context.Context, cfg *ContainerConfig) error {
	h := cfg.HostConfig
	if _, err := containerResourcesFromHostConfig(h); err != nil {
		return err
	}
	if h.Privileged {
		return fail(400, "privileged containers are not supported")
	}
	if len(h.CapAdd) != 0 || len(h.Devices) != 0 || len(h.DeviceRequests) != 0 || len(h.DeviceCgroupRules) != 0 {
		return fail(400, "additional capabilities and devices are not supported")
	}
	if len(h.SecurityOpt) != 0 {
		return fail(400, "security option overrides are not supported")
	}
	if len(h.Dns) != 0 || len(h.DnsOptions) != 0 || len(h.DnsSearch) != 0 {
		return fail(400, "container DNS overrides are not supported because dink owns scoped service discovery")
	}
	if h.PidMode != "" && h.PidMode != "private" || h.IpcMode != "" && h.IpcMode != "private" && h.IpcMode != "shareable" ||
		h.UTSMode != "" || h.UsernsMode != "" || h.CgroupnsMode == "host" {
		return fail(400, "host and shared namespaces are not supported")
	}
	if h.NetworkMode == "host" {
		return fail(400, "host network namespaces are not supported")
	}
	if strings.HasPrefix(h.NetworkMode, "container:") && strings.TrimSpace(strings.TrimPrefix(h.NetworkMode, "container:")) == "" {
		return fail(400, "network_mode container: requires a container reference")
	}
	if strings.HasPrefix(h.NetworkMode, "service:") && strings.TrimSpace(strings.TrimPrefix(h.NetworkMode, "service:")) == "" {
		return fail(400, "network_mode service: requires a service name")
	}
	if h.PublishAllPorts {
		return fail(400, "automatic publish-all allocation is not supported; request each port explicitly with an empty HostPort for an ephemeral host port")
	}
	if len(h.VolumesFrom) != 0 || h.VolumeDriver != "" {
		return fail(400, "volume-driver and volumes-from options are not supported")
	}
	if len(h.Sysctls) != 0 || len(h.Ulimits) != 0 || (h.OomKillDisable != nil && *h.OomKillDisable) {
		return fail(400, "namespace-level runtime tuning is not supported")
	}
	if h.RestartPolicy.Name != "" && h.RestartPolicy.Name != "no" && h.RestartPolicy.Name != "always" &&
		h.RestartPolicy.Name != "unless-stopped" && h.RestartPolicy.Name != "on-failure" {
		return fail(400, "unsupported restart policy: %s", h.RestartPolicy.Name)
	}
	if h.RestartPolicy.MaximumRetryCount != 0 {
		return fail(400, "bounded restart counts are not supported")
	}
	if cfg.NetworkDisabled && h.NetworkMode != "" && h.NetworkMode != "none" {
		return fail(400, "NetworkDisabled conflicts with NetworkMode")
	}
	for _, bind := range h.Binds {
		mount, err := parseBind(bind)
		if err != nil {
			return err
		}
		if gateReservedTarget(mount.Target) {
			return fail(400, "mount target %s is reserved for dink shared-network gating", mount.Target)
		}
		if mount.Type == "bind" {
			if err := e.validateBindMount(mount.Source, mount.Target, mount.ReadOnly, nil); err != nil {
				return err
			}
		}
	}
	for _, mount := range h.Mounts {
		if gateReservedTarget(mount.Target) {
			return fail(400, "mount target %s is reserved for dink shared-network gating", mount.Target)
		}
		if strings.EqualFold(mount.Type, "bind") || (mount.Type == "" && filepath.IsAbs(mount.Source)) {
			if err := e.validateBindMount(mount.Source, mount.Target, mount.ReadOnly, mount.BindOptions); err != nil {
				return err
			}
			continue
		}
		if err := validateMount(mount); err != nil {
			return err
		}
	}
	for path := range h.Tmpfs {
		if gateReservedTarget(path) {
			return fail(400, "mount target %s is reserved for dink shared-network gating", path)
		}
	}
	for port, bindings := range h.PortBindings {
		if _, _, err := parsePortSpec(port); err != nil {
			return err
		}
		if len(bindings) == 0 {
			return fail(400, "published port %s has no host binding", port)
		}
		for _, binding := range bindings {
			if err := validatePortBinding(binding); err != nil {
				return err
			}
		}
	}
	for _, variable := range cfg.Env {
		name, _, ok := strings.Cut(variable, "=")
		if !ok || !validEnvName(name) {
			return fail(400, "environment variable names must match [A-Za-z_][A-Za-z0-9_]*")
		}
	}
	_ = ctx
	return nil
}

func parsePortSpec(value string) (int, core.Protocol, error) {
	number, protocol, _ := strings.Cut(value, "/")
	port, err := strconv.Atoi(number)
	if err != nil || port < 1 || port > 65535 {
		return 0, "", fail(400, "invalid container port: %s", value)
	}
	switch strings.ToLower(protocol) {
	case "", "tcp":
		return port, core.ProtocolTCP, nil
	case "udp", "sctp":
		return 0, "", fail(400, "published %s ports are not supported; dink's port forwarder is TCP-only", strings.ToUpper(protocol))
	default:
		return 0, "", fail(400, "invalid port protocol: %s", protocol)
	}
}

func validatePortBinding(binding PortBinding) error {
	if binding.HostPort != "" {
		port, err := strconv.Atoi(binding.HostPort)
		if err != nil || port < 1 || port > 65535 {
			return fail(400, "published port HostPort must be empty for ephemeral allocation or a numeric port between 1 and 65535")
		}
	}
	if binding.HostIP != "" {
		ip := net.ParseIP(binding.HostIP)
		if ip == nil || ip.To4() == nil {
			return fail(400, "published ports require an IPv4 host address")
		}
	}
	return nil
}

func (e *Engine) resolveNetworks(ctx context.Context, cfg *ContainerConfig) ([]networkAttachment, error) {
	mode := cfg.HostConfig.NetworkMode
	if strings.HasPrefix(mode, "container:") || strings.HasPrefix(mode, "service:") {
		// Shared-network members inherit the owner's attachments at create
		// time; they never resolve a network of their own.
		return nil, nil
	}
	if mode == "none" {
		return nil, nil
	}
	if mode != "" && mode != "bridge" && mode != "default" {
		if _, _, err := e.findNetwork(ctx, mode); err != nil {
			return nil, err
		}
	}
	if len(cfg.NetworkingConfig.EndpointsConfig) == 0 {
		id := e.defaultNetworkID()
		name := "bridge"
		if mode != "" && mode != "bridge" && mode != "default" {
			_, network, err := e.findNetwork(ctx, mode)
			if err != nil {
				return nil, err
			}
			id, name = network.ID, network.Name
		}
		aliases := []string{}
		if cfg.Hostname != "" {
			aliases = append(aliases, cfg.Hostname)
		}
		return []networkAttachment{{Name: name, ID: id, Aliases: aliases}}, nil
	}
	names := sortedKeys(cfg.NetworkingConfig.EndpointsConfig)
	result := make([]networkAttachment, 0, len(names))
	for _, name := range names {
		endpoint := cfg.NetworkingConfig.EndpointsConfig[name]
		aliases := []string{}
		id := ""
		if name != "bridge" && name != "default" {
			_, network, err := e.findNetwork(ctx, name)
			if err != nil {
				return nil, err
			}
			id, name = network.ID, network.Name
		} else {
			id, name = e.defaultNetworkID(), "bridge"
		}
		if endpoint != nil {
			aliases = append(aliases, endpoint.Aliases...)
		}
		for _, alias := range aliases {
			if !validAlias(alias) {
				return nil, fail(400, "invalid network alias %q: aliases must be DNS labels", alias)
			}
		}
		result = append(result, networkAttachment{Name: name, ID: id, Aliases: uniqueStrings(aliases)})
	}
	return result, nil
}

func (e *Engine) defaultNetworkID() string { return "bridge-" + digest(e.scope)[:24] }

func (e *Engine) dnsZone(networks []networkAttachment) DNSZone {
	ids := make([]string, 0, len(networks))
	for _, network := range networks {
		ids = append(ids, network.ID)
	}
	sort.Strings(ids)
	ids = uniqueStrings(ids)
	return DNSZone{ID: digest(append([]string{e.scope}, ids...)...)[:24], NetworkIDs: ids}
}

func (e *Engine) podSpec(ctx context.Context, c ContainerRecord, materialize bool) (*core.Pod, error) {
	cfg, h := c.Config, c.Config.HostConfig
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
	imageRef := c.ImageRef
	if imageRef == "" {
		imageRef = c.Config.Image
	}
	workload := core.Container{
		Name: workloadContainer, Image: imageRef, Command: escapeExpansion(c.Command), Args: escapeExpansion(c.Args),
		WorkingDir: cfg.WorkingDir, TTY: cfg.Tty, Stdin: cfg.OpenStdin, StdinOnce: cfg.StdinOnce,
		SecurityContext: security, Env: podEnv(cfg.Env),
	}
	resources, err := containerResourcesFromHostConfig(h)
	if err != nil {
		return nil, err
	}
	workload.Resources = resources
	for _, target := range sortedKeys(cfg.ExposedPorts) {
		port, protocol, err := parsePortSpec(target)
		if err != nil {
			return nil, err
		}
		workload.Ports = append(workload.Ports, core.ContainerPort{ContainerPort: int32(port), Protocol: protocol})
	}
	for port, bindings := range h.PortBindings {
		number, protocol, err := parsePortSpec(port)
		if err != nil {
			return nil, err
		}
		for range bindings {
			present := false
			for _, existing := range workload.Ports {
				if int(existing.ContainerPort) == number && existing.Protocol == protocol {
					present = true
					break
				}
			}
			if !present {
				workload.Ports = append(workload.Ports, core.ContainerPort{ContainerPort: int32(number), Protocol: protocol})
			}
		}
	}
	pod := &core.Pod{
		ObjectMeta: e.metadata("pod", c.ID),
		Spec: core.PodSpec{
			AutomountServiceAccountToken: &disabled, EnableServiceLinks: &disabled,
			SecurityContext: &core.PodSecurityContext{SeccompProfile: &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault}},
			Hostname:        cfg.Hostname, RestartPolicy: core.RestartPolicyNever, Containers: []core.Container{workload},
		},
	}
	if materialize && e.cfg.ReservedSlots > 0 {
		name, err := e.podName(ctx, c.ID)
		if err != nil {
			return nil, err
		}
		pod.Name = name
	}
	pod.Labels[containerLabel] = shortID(c.ID)
	pod.Labels[workloadLabel] = "true"
	if platform := containerPlatform(c); !platform.IsZero() {
		pod.Spec.NodeSelector = map[string]string{}
		if platform.OS != "" {
			pod.Spec.NodeSelector[core.LabelOSStable] = platform.OS
		}
		if platform.Architecture != "" {
			pod.Spec.NodeSelector[core.LabelArchStable] = platform.Architecture
		}
		if len(pod.Spec.NodeSelector) == 0 {
			pod.Spec.NodeSelector = nil
		}
	}
	if c.DNSAddress != "" {
		pod.Spec.DNSPolicy = core.DNSNone
		pod.Spec.DNSConfig = &core.PodDNSConfig{
			Nameservers: []string{c.DNSAddress},
			// Only dink's own authoritative zone is searched. Adding Kubernetes
			// search suffixes would let a bare service name fall through to the
			// scoped resolver's upstream and reach cluster-internal Services.
			Searches: []string{e.cfg.DNSDomain},
			Options:  []core.PodDNSConfigOption{{Name: "ndots", Value: stringPtr("1")}},
		}
	} else {
		pod.Spec.DNSPolicy = core.DNSDefault
	}
	for _, network := range c.Networks {
		pod.Labels[networkMembership(network.ID)] = "true"
	}
	if c.DNSZoneID != "" {
		pod.Labels[dnsZoneLabel(c.DNSZoneID)] = "true"
	}
	switch h.RestartPolicy.Name {
	case "", "no":
	case "always", "unless-stopped":
		pod.Spec.RestartPolicy = core.RestartPolicyAlways
	case "on-failure":
		pod.Spec.RestartPolicy = core.RestartPolicyOnFailure
	}
	if check := cfg.Healthcheck; check != nil && len(check.Test) > 0 && check.Test[0] != "NONE" {
		command := append([]string{}, check.Test[1:]...)
		switch check.Test[0] {
		case "CMD-SHELL":
			command = []string{"/bin/sh", "-c", strings.Join(command, " ")}
		case "CMD":
		default:
			return nil, fail(400, "unknown healthcheck type: %s", check.Test[0])
		}
		workload.ReadinessProbe = &core.Probe{
			ProbeHandler:  core.ProbeHandler{Exec: &core.ExecAction{Command: command}},
			PeriodSeconds: seconds(check.Interval, 30), TimeoutSeconds: seconds(check.Timeout, 30),
			InitialDelaySeconds: seconds(check.StartPeriod, 0), FailureThreshold: int32(max(check.Retries, 3)),
		}
	}
	if err := e.attachMounts(ctx, &workload, &pod.Spec, h, c.ID, materialize); err != nil {
		return nil, err
	}
	for _, entry := range h.ExtraHosts {
		name, ip, ok := strings.Cut(entry, ":")
		if !ok || !validAlias(name) || net.ParseIP(ip) == nil {
			return nil, fail(400, "extra hosts must be NAME:IPv4")
		}
		pod.Spec.HostAliases = append(pod.Spec.HostAliases, core.HostAlias{IP: ip, Hostnames: []string{name}})
	}
	if image, err := e.findImage(ctx, c.ImageID); err == nil && image.PullSecret != "" {
		pod.Spec.ImagePullSecrets = []core.LocalObjectReference{{Name: image.PullSecret}}
	}
	pod.Spec.Containers[0] = workload
	return pod, nil
}

func podEnv(values []string) []core.EnvVar {
	result := make([]core.EnvVar, 0, len(values))
	for _, variable := range values {
		name, value, _ := strings.Cut(variable, "=")
		result = append(result, core.EnvVar{Name: name, Value: strings.ReplaceAll(value, "$", "$$")})
	}
	return result
}

func capabilityList(values []string) []core.Capability {
	result := make([]core.Capability, 0, len(values))
	for _, value := range values {
		result = append(result, core.Capability(strings.ToUpper(value)))
	}
	return result
}

func uniqueCapabilities(values []core.Capability) []core.Capability {
	seen := map[core.Capability]bool{}
	result := make([]core.Capability, 0, len(values))
	for _, value := range values {
		if !seen[value] {
			seen[value] = true
			result = append(result, value)
		}
	}
	return result
}

func (e *Engine) attachMounts(ctx context.Context, container *core.Container, spec *core.PodSpec, h HostConfig, containerID string, materialize bool) error {
	targets := map[string]bool{}
	addMount := func(mount core.VolumeMount, source core.VolumeSource) error {
		if !strings.HasPrefix(mount.MountPath, "/") {
			return fail(400, "mount target must be an absolute path")
		}
		if targets[mount.MountPath] {
			return fail(400, "duplicate mount target: %s", mount.MountPath)
		}
		targets[mount.MountPath] = true
		name := fmt.Sprintf("mount-%d", len(spec.Volumes))
		mount.Name = name
		container.VolumeMounts = append(container.VolumeMounts, mount)
		spec.Volumes = append(spec.Volumes, core.Volume{Name: name, VolumeSource: source})
		return nil
	}
	for index, bind := range h.Binds {
		mount, err := parseBind(bind)
		if err != nil {
			return err
		}
		if mount.Type == "bind" {
			var mountPoint core.VolumeMount
			var source core.VolumeSource
			var err error
			if mount.ReadOnly {
				mountPoint, source, err = e.projectReadOnlyBind(ctx, containerID, index, mount.Source, mount.Target, mount.ReadOnly, nil, materialize)
			} else {
				mountPoint, source, err = e.projectWritableBind(ctx, mount.Source, mount.Target, mount.ReadOnly, nil)
			}
			if err != nil {
				return err
			}
			if err := addMount(mountPoint, source); err != nil {
				return err
			}
			continue
		}
		volume, err := e.ensureVolume(ctx, mount.Source, map[string]string{"dink.io/implicit": "bind-volume"})
		if err != nil {
			return err
		}
		if err := addMount(core.VolumeMount{MountPath: mount.Target, ReadOnly: mount.ReadOnly}, core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: volume.PVCName}}); err != nil {
			return err
		}
	}
	for index, mount := range h.Mounts {
		if strings.EqualFold(mount.Type, "bind") || (mount.Type == "" && filepath.IsAbs(mount.Source)) {
			var mountPoint core.VolumeMount
			var source core.VolumeSource
			var err error
			if mount.ReadOnly {
				mountPoint, source, err = e.projectReadOnlyBind(ctx, containerID, len(h.Binds)+index, mount.Source, mount.Target, mount.ReadOnly, mount.BindOptions, materialize)
			} else {
				mountPoint, source, err = e.projectWritableBind(ctx, mount.Source, mount.Target, mount.ReadOnly, mount.BindOptions)
			}
			if err != nil {
				return err
			}
			if err := addMount(mountPoint, source); err != nil {
				return err
			}
			continue
		}
		switch strings.ToLower(mount.Type) {
		case "volume", "":
			if mount.Source == "" {
				mount.Source = "anon-" + newID()[:12]
			}
			labels := map[string]string(nil)
			subPath := ""
			if mount.VolumeOptions != nil {
				labels = mount.VolumeOptions.Labels
				subPath = mount.VolumeOptions.Subpath
			}
			volume, err := e.ensureVolume(ctx, mount.Source, labels)
			if err != nil {
				return err
			}
			if err := addMount(core.VolumeMount{MountPath: mount.Target, ReadOnly: mount.ReadOnly, SubPath: subPath}, core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: volume.PVCName, ReadOnly: mount.ReadOnly}}); err != nil {
				return err
			}
		case "tmpfs":
			empty := &core.EmptyDirVolumeSource{Medium: core.StorageMediumMemory}
			if mount.TmpfsOptions != nil && mount.TmpfsOptions.SizeBytes > 0 {
				quantity := resource.MustParse(fmt.Sprintf("%d", mount.TmpfsOptions.SizeBytes))
				empty.SizeLimit = &quantity
			}
			if err := addMount(core.VolumeMount{MountPath: mount.Target}, core.VolumeSource{EmptyDir: empty}); err != nil {
				return err
			}
		default:
			return fail(400, "unsupported mount type: %s", mount.Type)
		}
	}
	for path := range h.Tmpfs {
		if err := addMount(core.VolumeMount{MountPath: path}, core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{Medium: core.StorageMediumMemory}}); err != nil {
			return err
		}
	}
	return nil
}

func parseBind(value string) (Mount, error) {
	parts := strings.Split(value, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return Mount{}, fail(400, "bind syntax must be SOURCE:TARGET[:ro]")
	}
	mount := Mount{Type: "volume", Source: parts[0], Target: parts[1]}
	if filepath.IsAbs(mount.Source) {
		mount.Type = "bind"
	}
	if mount.Source == "" || mount.Target == "" {
		return Mount{}, fail(400, "volume source and target are required")
	}
	if len(parts) == 3 {
		if parts[2] != "ro" && parts[2] != "rw" {
			return Mount{}, fail(400, "mount options must be ro or rw")
		}
		mount.ReadOnly = parts[2] == "ro"
	}
	return mount, nil
}

func validateMount(mount Mount) error {
	if mount.Target == "" || !strings.HasPrefix(mount.Target, "/") {
		return fail(400, "mount target must be an absolute path")
	}
	if mount.Type == "bind" || filepath.IsAbs(mount.Source) {
		return fail(400, "bind mounts must be read-only and use an authorized bind source root")
	}
	if mount.TmpfsOptions != nil && mount.Type != "tmpfs" {
		return fail(400, "tmpfs options require mount type tmpfs")
	}
	return nil
}

func escapeExpansion(values []string) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = strings.ReplaceAll(value, "$", "$$")
	}
	return result
}

func seconds(value time.Duration, fallback int32) int32 {
	if value <= 0 {
		return fallback
	}
	return int32((value + time.Second - 1) / time.Second)
}

func (e *Engine) start(ctx context.Context, record *core.ConfigMap, c ContainerRecord) error {
	if c.PodGroupOwnerID != "" {
		return e.startGroupMember(ctx, record, c)
	}
	old, err := e.pod(ctx, c.ID)
	if err != nil {
		return err
	}
	if old != nil {
		state := e.stateFor(ctx, c, old)
		if state.Running || state.Status == "created" || state.Restarting {
			return fail(304, "container is already started")
		}
		if err := e.deletePod(ctx, old, nil); err != nil {
			return err
		}
	}
	if c.ImageRef == "" {
		image, err := e.findImage(ctx, c.ImageID)
		if err != nil {
			return err
		}
		c.ImageRef = image.DigestRef
		if c.ImageRef == "" {
			c.ImageRef = image.Ref
		}
		if c.Platform == "" {
			if selected := imagePlatform(image); !selected.IsZero() {
				c.Platform = selected.String()
			}
		}
	} else if c.Platform == "" {
		// Older records predate platform tracking. Fill it in when the image is
		// still known so scheduling constraints apply, but never fail a start
		// that already has an immutable image reference.
		if image, err := e.findImage(ctx, c.ImageID); err == nil {
			if selected := imagePlatform(image); !selected.IsZero() {
				c.Platform = selected.String()
			}
		}
	}
	if len(c.Networks) > 0 {
		zone := e.dnsZone(c.Networks)
		address, err := e.dns.Ensure(ctx, zone)
		if err != nil {
			return err
		}
		c.DNSZoneID, c.DNSAddress = zone.ID, address
		if err := e.ensureNetworkPolicies(ctx, c.Networks); err != nil {
			return err
		}
	}
	joiners, err := e.groupJoiners(ctx, c.ID)
	if err != nil {
		return err
	}
	pod, err := e.podSpecGroup(ctx, c, joiners, true)
	if err != nil {
		return err
	}
	c.MountSecrets = podHasMountSecrets(pod)
	c.StartGeneration++
	c.Paused = false
	c.LogTail, c.LogTruncated, c.LogCaptured = nil, false, false
	if err := e.updateRecord(ctx, record, c); err != nil {
		return err
	}
	created, err := e.client.CoreV1().Pods(e.namespace).Create(ctx, pod, meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return fail(409, "Kubernetes pod name is already occupied")
	}
	if err != nil {
		return err
	}
	e.emitContainer("start", c, nil)
	if err := e.waitForStart(ctx, created); err != nil {
		return err
	}
	if c.DNSZoneID != "" {
		if err := e.syncDNSForContainer(ctx, c); err != nil {
			e.logf("sync DNS after start %s: %v", c.Name, err)
		}
	}
	if err := e.publishContainerPorts(ctx, c.ID, created); err != nil {
		_ = e.deletePod(context.WithoutCancel(ctx), created, int64Ptr(0))
		return err
	}
	if c.AutoRemove {
		go e.autoRemove(created, c.ID, c.StartGeneration, c.kubeContainer())
	}
	return nil
}

func (e *Engine) autoRemove(pod *core.Pod, containerID string, generation int64, containerName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
	defer cancel()
	if err := e.waitForWorkloadExit(ctx, pod, containerName); err != nil {
		e.logf("auto-remove watcher for %s stopped before the workload exited: %v", containerID, err)
		return
	}
	if err := e.finishAutoRemove(ctx, pod, containerID, generation); err != nil {
		e.logf("auto-remove container %s: %v", containerID, err)
	}
}

// waitForWorkloadExit waits until the owned Pod is gone, replaced by a new
// generation, or its workload container has terminated. Transient API errors
// are retried with bounded backoff rather than abandoning the watcher, so a
// daemon restart or temporary apiserver outage cannot leak an --rm container.
func (e *Engine) waitForWorkloadExit(ctx context.Context, pod *core.Pod, containerName string) error {
	delay := 250 * time.Millisecond
	for {
		current, err := e.client.CoreV1().Pods(e.namespace).Get(ctx, pod.Name, meta.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return nil
		case err != nil:
			e.logf("auto-remove watcher for %s: %v", pod.Name, err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			if delay < 30*time.Second {
				delay *= 2
			}
			continue
		}
		delay = 250 * time.Millisecond
		if current.UID != pod.UID {
			return nil
		}
		if current.Status.Phase == core.PodSucceeded || current.Status.Phase == core.PodFailed {
			return nil
		}
		for _, status := range current.Status.ContainerStatuses {
			if status.Name == containerName && status.State.Terminated != nil {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (e *Engine) finishAutoRemove(ctx context.Context, pod *core.Pod, containerID string, generation int64) error {
	// Run the normal removal path so DNS, exec records, mount secrets, port
	// publishers, and the owned Pod are all reconciled. The generation check
	// prevents a watcher from a previous start from deleting a restarted
	// container, and deletePod's UID precondition prevents deleting a Pod from
	// a newer generation.
	backoff := 100 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < 8; attempt++ {
		record, c, err := e.findContainer(ctx, containerID)
		if err != nil {
			if statusOf(err) != http.StatusNotFound {
				return err
			}
			return nil
		}
		if c.StartGeneration != generation {
			return nil
		}
		current, err := e.podFor(ctx, c)
		if err != nil {
			return err
		}
		var expected types.UID
		if pod != nil {
			expected = pod.UID
		}
		if current != nil && expected != "" && current.UID != expected {
			return nil
		}
		if current != nil {
			drainCtx, cancel := context.WithTimeout(ctx, autoRemoveAttachDrain)
			drainErr := e.waitForAttachDrain(drainCtx, containerID)
			cancel()
			if drainErr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				e.logf("auto-remove %s: attach did not finish before Pod deletion: %v", c.Name, drainErr)
			}
		}
		// Retain the final exit status before the record disappears. A wait
		// that is registered for next-exit can otherwise observe the record
		// deletion (404) and report the zero value while the workload really
		// exited non-zero, which breaks `docker compose run --rm` exit codes.
		if code, ok := autoRemoveExitCode(e, ctx, c, current); ok {
			e.rememberExit(c.ID, c.StartGeneration, code)
		}
		err = e.removeContainerResources(ctx, record, c, true, expected)
		if apierrors.IsConflict(err) {
			lastErr = err
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
			continue
		}
		return err
	}
	return fmt.Errorf("gave up after repeated resourceVersion conflicts: %w", lastErr)
}

// autoRemoveExitCode returns the workload's final exit status when it is
// already known. It is used to retain the status across the record deletion
// performed by the auto-remove watcher.
func autoRemoveExitCode(e *Engine, ctx context.Context, c ContainerRecord, pod *core.Pod) (int32, bool) {
	if pod != nil {
		state := e.stateFor(ctx, c, pod)
		if state.Status == "exited" || state.Status == "dead" {
			return state.ExitCode, true
		}
		if pod.Status.Phase == core.PodSucceeded || pod.Status.Phase == core.PodFailed {
			return state.ExitCode, true
		}
		return 0, false
	}
	if c.Stopped != nil && (c.Stopped.Status == "exited" || c.Stopped.Status == "dead") {
		return c.Stopped.ExitCode, true
	}
	return 0, false
}

// removeContainerResources implements Docker container removal semantics for
// both the DELETE endpoint and the auto-remove watcher. Shared-network members
// only remove their own record; owners delete the owned Pod and reconcile the
// resources derived from it.
func (e *Engine) removeContainerResources(ctx context.Context, record *core.ConfigMap, c ContainerRecord, force bool, expectedPodUID types.UID) error {
	if c.PodGroupOwnerID != "" {
		pod, err := e.podFor(ctx, c)
		if err != nil {
			return err
		}
		exitCode := int32(0)
		running := false
		if pod != nil {
			state := e.stateFor(ctx, c, pod)
			exitCode = state.ExitCode
			if state.Running {
				if !force {
					return fail(409, "container is running; stop it or use force")
				}
				exitCode = 137
				running = true
			}
		} else if c.Stopped != nil {
			exitCode = c.Stopped.ExitCode
		}
		if running {
			zero := int64(0)
			if err := e.stopGroupMember(ctx, record, c, &zero); err != nil {
				return err
			}
		}
		// A wait accepted before this request must receive the removal exit
		// status. A fresh wait still starts with findContainer and therefore
		// continues to report 404 after the record is gone.
		e.rememberExit(c.ID, c.StartGeneration, exitCode)
		if err := e.removeExecRecords(ctx, c.ID); err != nil {
			return err
		}
		if err := e.cleanupMountSecrets(ctx, c); err != nil {
			return err
		}
		if err := e.removeRecord(ctx, record); err != nil {
			return err
		}
		e.emitContainer("destroy", c, nil)
		return nil
	}
	pod, err := e.podFor(ctx, c)
	if err != nil {
		return err
	}
	exitCode := int32(0)
	if pod != nil {
		// A restart may have replaced the Pod after a stale watcher began. The
		// generation check above normally catches that, but re-checking the
		// captured UID here closes the race between that check and this fetch.
		if expectedPodUID != "" && pod.UID != expectedPodUID {
			return nil
		}
		state := e.stateFor(ctx, c, pod)
		exitCode = state.ExitCode
		if state.Running {
			if !force {
				return fail(409, "container is running; stop it or use force")
			}
			// Docker's forced removal terminates a running workload with
			// SIGKILL, which is reported to outstanding waiters as 137.
			exitCode = 137
		}
		grace := int64(10)
		if force {
			grace = 0
		}
		if err := e.deletePod(ctx, pod, &grace); err != nil {
			return err
		}
		joinerExit := int32(143)
		if force {
			joinerExit = 137
		}
		e.markGroupJoinersStopped(ctx, c.ID, joinerExit)
	} else if c.Stopped != nil {
		exitCode = c.Stopped.ExitCode
	}
	e.rememberExit(c.ID, c.StartGeneration, exitCode)
	e.closePublishers(c.ID)
	if err := e.syncDNSAfterRemoval(ctx, c); err != nil {
		e.logf("sync DNS after remove %s: %v", c.Name, err)
	}
	if err := e.removeExecRecords(ctx, c.ID); err != nil {
		return err
	}
	if err := e.cleanupMountSecrets(ctx, c); err != nil {
		return err
	}
	if err := e.removeRecord(ctx, record); err != nil {
		return err
	}
	e.emitContainer("destroy", c, nil)
	return nil
}

func (e *Engine) waitForStart(ctx context.Context, pod *core.Pod) error {
	timeout := time.NewTimer(5 * time.Minute)
	defer timeout.Stop()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		current, err := e.client.CoreV1().Pods(e.namespace).Get(ctx, pod.Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return fail(409, "Kubernetes pod disappeared during start")
		}
		if err != nil {
			return err
		}
		if !e.owns(current, "pod") || current.UID != pod.UID {
			return fail(409, "Kubernetes pod identity changed during start")
		}
		if current.Status.PodIP != "" {
			for _, status := range current.Status.ContainerStatuses {
				if status.Name == workloadContainer && (status.State.Running != nil || status.State.Terminated != nil) {
					return nil
				}
			}
		}
		if current.Status.Phase == core.PodFailed {
			return fail(500, "container failed to start: %s", current.Status.Message)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			return fail(504, "timed out waiting for container to start")
		case <-ticker.C:
		}
	}
}

func (e *Engine) deletePod(ctx context.Context, pod *core.Pod, grace *int64) error {
	if pod == nil {
		return nil
	}
	if !e.owns(pod, "pod") {
		return fail(409, "refusing to delete an unowned Kubernetes pod")
	}
	err := e.client.CoreV1().Pods(e.namespace).Delete(ctx, pod.Name, meta.DeleteOptions{
		GracePeriodSeconds: grace, Preconditions: &meta.Preconditions{UID: &pod.UID},
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return poll(ctx, func() (bool, error) {
		next, err := e.client.CoreV1().Pods(e.namespace).Get(ctx, pod.Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return next.UID != pod.UID, nil
	})
}

func (e *Engine) stop(ctx context.Context, record *core.ConfigMap, c ContainerRecord, grace *int64) error {
	if c.PodGroupOwnerID != "" {
		return e.stopGroupMember(ctx, record, c, grace)
	}
	pod, err := e.podFor(ctx, c)
	if err != nil {
		return err
	}
	if pod == nil {
		return fail(304, "container is not running")
	}
	state := e.stateFor(ctx, c, pod)
	if !state.Running && state.Status != "created" && !state.Restarting {
		return fail(304, "container is not running")
	}
	e.closePublishers(c.ID)
	state.Status, state.Running, state.Restarting = "exited", false, false
	state.Paused = false
	state.ExitCode = 143
	if grace != nil && *grace == 0 {
		state.ExitCode = 137
	}
	state.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	c.Stopped = &state
	c.Paused = false
	c.LogTail, c.LogTruncated, c.LogCaptured = e.captureRetainedLogTail(ctx, pod, c)
	if err := e.updateRecord(ctx, record, c); err != nil {
		return err
	}
	if err := e.deletePod(ctx, pod, grace); err != nil {
		return err
	}
	joinerExit := int32(143)
	if grace != nil && *grace == 0 {
		joinerExit = 137
	}
	e.markGroupJoinersStopped(ctx, c.ID, joinerExit)
	e.emitContainer("stop", c, nil)
	if c.DNSZoneID != "" {
		if err := e.syncDNSForContainer(ctx, c); err != nil {
			e.logf("sync DNS after stop %s: %v", c.Name, err)
		}
	}
	return nil
}

func (e *Engine) inspectContainer(ctx context.Context, c ContainerRecord) (object, error) {
	pod, err := e.podFor(ctx, c)
	if err != nil {
		return nil, err
	}
	state := e.stateFor(ctx, c, pod)
	ip := ""
	if pod != nil {
		ip = pod.Status.PodIP
	}
	networks := map[string]object{}
	for _, network := range c.Networks {
		networks[network.Name] = object{
			"NetworkID": network.ID, "EndpointID": digest(c.ID, network.ID)[:16], "Aliases": network.Aliases,
			"IPAddress": ip, "IPPrefixLen": 0, "Gateway": "", "GlobalIPv6Address": "", "GlobalIPv6PrefixLen": 0, "MacAddress": "",
		}
	}
	mounts := []object{}
	for _, bind := range c.Config.HostConfig.Binds {
		mount, _ := parseBind(bind)
		if mount.Type == "bind" {
			mounts = append(mounts, object{"Type": "bind", "Source": mount.Source, "Destination": mount.Target, "Mode": map[bool]string{true: "ro", false: "rw"}[mount.ReadOnly], "RW": !mount.ReadOnly, "Propagation": ""})
			continue
		}
		mounts = append(mounts, object{"Type": "volume", "Name": mount.Source, "Source": mount.Source, "Destination": mount.Target, "Driver": "kubernetes", "Mode": map[bool]string{true: "ro", false: "rw"}[mount.ReadOnly], "RW": !mount.ReadOnly, "Propagation": ""})
	}
	for _, mount := range c.Config.HostConfig.Mounts {
		switch {
		case strings.EqualFold(mount.Type, "tmpfs"):
			mounts = append(mounts, object{"Type": "tmpfs", "Source": "", "Destination": mount.Target, "Mode": "", "RW": !mount.ReadOnly})
		case strings.EqualFold(mount.Type, "bind") || filepath.IsAbs(mount.Source):
			mounts = append(mounts, object{"Type": "bind", "Source": mount.Source, "Destination": mount.Target, "Mode": map[bool]string{true: "ro", false: "rw"}[mount.ReadOnly], "RW": !mount.ReadOnly, "Propagation": ""})
		default:
			mounts = append(mounts, object{"Type": "volume", "Name": mount.Source, "Source": mount.Source, "Destination": mount.Target, "Driver": "kubernetes", "Mode": map[bool]string{true: "ro", false: "rw"}[mount.ReadOnly], "RW": !mount.ReadOnly, "Propagation": ""})
		}
	}
	path, args := "", []string{}
	if len(c.Command) > 0 {
		path = c.Command[0]
		args = append(append([]string{}, c.Command[1:]...), c.Args...)
	}
	platform := "linux"
	if selected := containerPlatform(c); selected.OS != "" {
		// Docker's ContainerInspect.Platform is the container OS, not the full
		// os/architecture/variant tuple. Report the OS derived from the image
		// platform selected at create time.
		platform = selected.OS
	}
	return object{
		"Id": c.ID, "Name": "/" + c.Name, "Created": c.Created.UTC().Format(time.RFC3339Nano),
		"Path": path, "Args": args, "State": state, "Image": c.ImageID, "ResolvConfPath": "", "HostnamePath": "",
		"HostsPath": "", "LogPath": "", "RestartCount": 0, "Driver": "kubernetes", "Platform": platform,
		"MountLabel": "", "ProcessLabel": "", "AppArmorProfile": "", "ExecIDs": nil,
		"Config": c.Config, "HostConfig": c.Config.HostConfig,
		"NetworkSettings": object{"Bridge": "", "SandboxID": "", "HairpinMode": false, "LinkLocalIPv6Address": "",
			"LinkLocalIPv6PrefixLen": 0, "Ports": publishedPortMap(c.PublishedPorts), "SandboxKey": "",
			"SecondaryIPAddresses": nil, "SecondaryIPv6Addresses": nil, "EndpointID": "", "Gateway": "",
			"GlobalIPv6Address": "", "GlobalIPv6PrefixLen": 0, "IPAddress": ip, "IPPrefixLen": 0,
			"IPv6Gateway": "", "MacAddress": "", "Networks": networks},
		"Mounts": mounts,
	}, nil
}

func portsSummary(bindings map[string][]PortBinding) []object {
	result := []object{}
	for _, spec := range sortedKeys(bindings) {
		containerPort, protocol, err := parsePortSpec(spec)
		if err != nil {
			continue
		}
		for _, entry := range bindings[spec] {
			hostPort, _ := strconv.Atoi(entry.HostPort)
			result = append(result, object{
				"IP": entry.HostIP, "PrivatePort": containerPort, "PublicPort": hostPort,
				"Type": strings.ToLower(string(protocol)),
			})
		}
	}
	return result
}

func publishedPortMap(bindings map[string][]PortBinding) map[string][]object {
	result := map[string][]object{}
	for port, entries := range bindings {
		for _, entry := range entries {
			result[port] = append(result[port], object{"HostIp": entry.HostIP, "HostPort": entry.HostPort})
		}
	}
	return result
}

func (e *Engine) containerRoutes() {
	e.handle("HEAD /containers/{id}/archive", false, e.containerArchiveStat)
	e.handle("GET /containers/{id}/archive", false, e.containerArchiveGet)
	e.handle("PUT /containers/{id}/archive", false, e.containerArchivePut)
	e.handle("GET /containers/{id}/export", false, e.exportContainer)
	e.handle("GET /containers/{id}/changes", false, e.containerChanges)
	e.handle("POST /containers/create", true, e.createContainer)
	e.handle("POST /containers/{id}/rename", true, e.renameContainer)
	e.handle("GET /containers/json", false, e.listContainers)
	e.handle("GET /containers/{id}/json", false, func(w http.ResponseWriter, r *http.Request) error {
		_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
		if err != nil {
			return err
		}
		view, err := e.inspectContainer(r.Context(), c)
		if err != nil {
			return err
		}
		jsonResponse(w, 200, view)
		return nil
	})
	e.handle("POST /containers/{id}/start", true, func(w http.ResponseWriter, r *http.Request) error {
		record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
		if err != nil {
			return err
		}
		if err := e.start(r.Context(), record, c); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})
	e.handle("POST /containers/{id}/stop", true, func(w http.ResponseWriter, r *http.Request) error {
		record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
		if err != nil {
			return err
		}
		grace, err := parseGrace(r)
		if err != nil {
			return err
		}
		if err := e.stop(r.Context(), record, c, grace); err != nil {
			if statusOf(err) == 304 {
				w.WriteHeader(http.StatusNotModified)
				return nil
			}
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})
	e.handle("POST /containers/{id}/restart", true, func(w http.ResponseWriter, r *http.Request) error {
		record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
		if err != nil {
			return err
		}
		grace, err := parseGrace(r)
		if err != nil {
			return err
		}
		if err := e.stop(r.Context(), record, c, grace); err != nil && statusOf(err) != 304 {
			return err
		}
		record, c, err = e.findContainer(r.Context(), c.ID)
		if err != nil {
			return err
		}
		if err := e.start(r.Context(), record, c); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})
	e.handle("POST /containers/{id}/kill", true, e.killContainer)
	e.handle("DELETE /containers/{id}", true, func(w http.ResponseWriter, r *http.Request) error {
		record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
		if err != nil {
			return err
		}
		force := queryTrue(r, "force")
		if err := e.removeContainerResources(r.Context(), record, c, force, ""); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})
	e.handle("POST /containers/{id}/wait", false, e.waitContainer)
	e.handle("GET /containers/{id}/logs", false, e.containerLogs)
	e.handle("POST /containers/{id}/attach", false, e.containerAttach)
	e.handle("GET /containers/{id}/attach/ws", false, e.containerAttachWebSocket)
	e.handle("POST /containers/{id}/exec", true, e.createExec)
	e.handle("GET /exec/{id}/json", false, e.inspectExec)
	e.handle("POST /exec/{id}/start", false, e.startExec)
	e.handle("POST /containers/{id}/resize", false, e.containerResize)
	e.handle("POST /exec/{id}/resize", false, e.execResize)
}

func (e *Engine) renameContainer(w http.ResponseWriter, r *http.Request) error {
	record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	if len(validation.IsDNS1123Label(name)) != 0 {
		return fail(400, "the new container name must be a DNS label")
	}
	if name == c.Name {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	if _, existing, err := e.findContainer(r.Context(), name); err == nil {
		if existing.ID != c.ID {
			return fail(409, "Conflict. The container name %q is already in use", name)
		}
	} else if statusOf(err) != 404 {
		return err
	}
	previous := c.Name
	c.Name = name
	if err := e.updateRecord(r.Context(), record, c); err != nil {
		return err
	}
	e.emitContainer("rename", c, map[string]string{"oldName": previous})
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (e *Engine) listContainers(w http.ResponseWriter, r *http.Request) error {
	filters, err := parseFilters(r)
	if err != nil {
		return err
	}
	if err := validateListFilters(filters); err != nil {
		return err
	}
	showAll := queryTrue(r, "all")
	for _, status := range filters["status"] {
		if !dockerContainerStates[status] {
			return fail(400, "invalid filter 'status=%s': invalid container state", status)
		}
		// Docker implies all=true when a status filter is present.
		showAll = true
	}
	for _, health := range filters["health"] {
		if !dockerHealthStates[health] {
			return fail(400, "invalid filter 'health=%s': invalid health status", health)
		}
	}
	limit, err := parseListLimit(r.URL.Query().Get("limit"))
	if err != nil {
		return err
	}
	exitCodes, err := parseListExitCodes(filters["exited"])
	if err != nil {
		return err
	}
	isTask, isTaskSet, err := parseListBoolFilter("is-task", filters["is-task"])
	if err != nil {
		return err
	}
	publish, err := parseListPortFilter("publish", filters["publish"])
	if err != nil {
		return err
	}
	expose, err := parseListPortFilter("expose", filters["expose"])
	if err != nil {
		return err
	}
	ancestors, err := e.resolveAncestors(r.Context(), filters["ancestor"])
	if err != nil {
		return err
	}
	beforeID, err := e.resolveListReference(r.Context(), filters["before"])
	if err != nil {
		return err
	}
	sinceID, err := e.resolveListReference(r.Context(), filters["since"])
	if err != nil {
		return err
	}
	nameFilter := compileNameFilters(filters["name"])
	records, err := e.records(r.Context(), "container")
	if err != nil {
		return err
	}
	entries := make([]containerListEntry, 0, len(records))
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			return err
		}
		pod, err := e.podFor(r.Context(), c)
		if err != nil {
			return err
		}
		entries = append(entries, containerListEntry{record: c, state: e.stateFor(r.Context(), c, pod), pod: pod})
	}
	sortContainerList(entries)
	result := []object{}
	for _, entry := range entries {
		c, state := entry.record, entry.state
		// Docker's before/since are exclusive bounds in newest-first order.
		if beforeID != "" {
			if c.ID == beforeID {
				beforeID = ""
			}
			continue
		}
		if sinceID != "" && c.ID == sinceID {
			break
		}
		if limit > 0 && len(result) >= limit {
			break
		}
		// A non-zero limit implies all states, like Docker's --last.
		if !showAll && limit <= 0 && !state.Running && state.Status != "restarting" {
			continue
		}
		if isTaskSet && isTask {
			// dink has no Swarm tasks, so is-task=true matches nothing.
			continue
		}
		if !matchesLabels(c.Config.Labels, filters["label"]) ||
			!nameFilter.match(c.Name) ||
			!matchesAny(filters["id"], func(value string) bool { return strings.HasPrefix(c.ID, value) }) ||
			!matchesAny(filters["status"], func(value string) bool { return value == state.Status }) ||
			!matchesAny(filters["health"], func(value string) bool { return value == containerHealth(state) }) ||
			!matchContainerExit(exitCodes, state) ||
			!matchContainerAncestor(ancestors, c) ||
			!matchContainerNetwork(filters["network"], c) ||
			!matchContainerVolumes(filters["volume"], c) ||
			!matchContainerPorts(publish, expose, c) {
			continue
		}
		result = append(result, object{
			"Id": c.ID, "Names": []string{"/" + c.Name}, "Created": c.Created.Unix(),
			"State": state.Status, "Status": containerSummaryStatus(c, state), "Image": c.Config.Image, "ImageID": c.ImageID,
			"Command": strings.Join(append(append([]string{}, c.Command...), c.Args...), " "),
			"Labels":  c.Config.Labels, "Ports": portsSummary(c.PublishedPorts), "Mounts": []object{},
			"NetworkSettings": object{"Networks": networkSettingsSummary(c, entry.pod)},
		})
	}
	jsonResponse(w, 200, result)
	return nil
}

// containerSummaryStatus renders the human-readable Status column of
// GET /containers/json. State stays the raw Docker state used by the status
// filter; Status mirrors Docker's presentation such as "Up 2 minutes",
// "Paused" or "Exited (0) 5 seconds ago".
func containerSummaryStatus(c ContainerRecord, state ContainerState) string {
	switch state.Status {
	case "paused":
		return "Paused"
	case "running":
		started := c.Created
		if value, err := time.Parse(time.RFC3339Nano, state.StartedAt); err == nil {
			started = value
		}
		return "Up " + humanDuration(time.Since(started))
	case "restarting":
		return "Restarting"
	case "exited":
		finished := time.Now()
		if value, err := time.Parse(time.RFC3339Nano, state.FinishedAt); err == nil {
			finished = value
		}
		return fmt.Sprintf("Exited (%d) %s ago", state.ExitCode, humanDuration(time.Since(finished)))
	case "dead":
		return "Dead"
	default:
		return "Created"
	}
}

// humanDuration follows Docker's coarse duration rounding closely enough for
// the ps Status column without depending on its units package.
func humanDuration(value time.Duration) string {
	if value < time.Second {
		return "Less than a second"
	}
	if seconds := int(value / time.Second); seconds < 60 {
		if seconds == 1 {
			return "1 second"
		}
		return fmt.Sprintf("%d seconds", seconds)
	}
	if minutes := int(value / time.Minute); minutes < 60 {
		if minutes == 1 {
			return "About a minute"
		}
		return fmt.Sprintf("%d minutes", minutes)
	}
	if hours := int(value / time.Hour); hours < 48 {
		if hours == 1 {
			return "About an hour"
		}
		return fmt.Sprintf("%d hours", hours)
	}
	days := int(value / (24 * time.Hour))
	if days == 1 {
		return "1 day"
	}
	return fmt.Sprintf("%d days", days)
}

func networkSettingsSummary(c ContainerRecord, pod *core.Pod) map[string]object {
	ip := ""
	if pod != nil {
		ip = pod.Status.PodIP
	}
	result := map[string]object{}
	for _, network := range c.Networks {
		result[network.Name] = object{"NetworkID": network.ID, "IPAddress": ip, "Aliases": network.Aliases}
	}
	return result
}

func (e *Engine) waitContainer(w http.ResponseWriter, r *http.Request) error {
	record, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	recordName := record.Name
	condition := r.URL.Query().Get("condition")
	if condition != "" && condition != "not-running" && condition != "next-exit" && condition != "removed" {
		return fail(400, "invalid wait condition")
	}
	// Capture the lifecycle state at acceptance. Moby registers next-exit
	// waits even when the container has already exited: conditionAlreadyMet is
	// always false for next-exit, so such a wait blocks for a subsequent exit
	// (or removal) instead of returning the old status immediately. Keeping
	// the baseline Pod UID and start generation also prevents a failed restart
	// from being mistaken for a new exit generation.
	initialPod, err := e.podFor(r.Context(), c)
	if err != nil {
		return err
	}
	initialState := e.stateFor(r.Context(), c, initialPod)
	baselineGeneration := c.StartGeneration
	baselinePodUID := types.UID("")
	if initialPod != nil {
		baselinePodUID = initialPod.UID
	}
	baselineExited := initialState.Status == "exited" || initialState.Status == "dead"
	// Docker clients wait for the response status line before treating the
	// wait as registered (Compose starts a wait, then issues start only after
	// this request has been accepted). Send and flush the headers immediately;
	// the JSON result is written once the requested condition is met.
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
	var code int32
	err = poll(r.Context(), func() (bool, error) {
		_, current, err := e.findContainerRecordByObjectName(r.Context(), recordName, c.ID)
		if statusOf(err) == 404 {
			// Docker's removed condition reports the container's terminal
			// result at removal time. Removal can be retried across a restart
			// in rare failure paths, so more than one retained generation may
			// exist for the same ID; prefer the latest rather than a stale
			// baseline tombstone. Every other condition matches the exact
			// accepted start generation so a restarted container cannot satisfy
			// an older wait.
			var retained int32
			var ok bool
			if condition == "removed" {
				retained, ok = e.retainedExitForID(c.ID)
			} else {
				retained, ok = e.retainedExit(c.ID, c.StartGeneration)
			}
			if ok {
				code = retained
				return true, nil
			}
			// The record disappeared before any exit status was retained, for
			// example because the record was deleted outside the daemon. Report
			// an error for every condition rather than inventing a zero exit.
			return true, fmt.Errorf("container %s was removed before its exit status was observed", c.ID)
		}
		if err != nil {
			return false, err
		}
		if condition == "removed" {
			return false, nil
		}
		pod, err := e.podFor(r.Context(), current)
		if err != nil {
			return false, err
		}
		state := e.stateFor(r.Context(), current, pod)
		code = state.ExitCode
		if condition == "next-exit" {
			exited := state.Status == "exited" || state.Status == "dead" || state.Status == "restarting"
			if !baselineExited {
				return exited, nil
			}
			// The wait was registered while the previous execution had
			// already exited. Require a new start generation and a new Pod
			// before accepting an exit, so the old status cannot satisfy it.
			if current.StartGeneration == baselineGeneration {
				return false, nil
			}
			if pod == nil || pod.UID == baselinePodUID {
				return false, nil
			}
			return exited, nil
		}
		// WaitConditionNotRunning resolves as soon as the container is not
		// running, which includes a container that was created but never
		// started (Docker reports exit code 0 in that case). Moby implements
		// this as `conditionAlreadyMet: !state.Running`.
		return !state.Running, nil
	})
	if r.Context().Err() != nil {
		return nil
	}
	result := object{"StatusCode": code}
	if err != nil {
		result["Error"] = object{"Message": err.Error()}
	}
	_ = json.NewEncoder(w).Encode(result)
	return nil
}

func parseGrace(r *http.Request) (*int64, error) {
	for _, key := range []string{"t", "timeout"} {
		if value := r.URL.Query().Get(key); value != "" {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return nil, fail(400, "stop timeout must be a non-negative integer")
			}
			return &parsed, nil
		}
	}
	return nil, nil
}

func (e *Engine) publishContainerPorts(ctx context.Context, id string, pod *core.Pod) error {
	record, c, err := e.findContainer(ctx, id)
	if err != nil {
		return err
	}
	publishers := []Publisher{}
	effective := map[string][]PortBinding{}
	closeNew := func() {
		for _, value := range publishers {
			_ = value.Close()
		}
	}
	for _, spec := range sortedKeys(c.Config.HostConfig.PortBindings) {
		containerPort, _, err := parsePortSpec(spec)
		if err != nil {
			closeNew()
			return err
		}
		previous := c.PublishedPorts[spec]
		for index, binding := range c.Config.HostConfig.PortBindings[spec] {
			hostIP := binding.HostIP
			if hostIP == "" {
				hostIP = "0.0.0.0"
			}
			hostPort := 0
			if binding.HostPort != "" {
				hostPort, _ = strconv.Atoi(binding.HostPort)
			} else if index < len(previous) && previous[index].HostIP == hostIP {
				// Preserve the effective ephemeral allocation across stop/start and
				// daemon restart, matching Docker's stable host-port assignment for
				// the lifetime of the container.
				hostPort, _ = strconv.Atoi(previous[index].HostPort)
			}
			// The publisher outlives the HTTP request that started the container.
			// Tie its lifetime to the daemon context; otherwise the response
			// cancellation would immediately tear down every published port.
			publisher, err := e.ports.Publish(e.ctx, pod.Name, pod.UID, hostIP, hostPort, containerPort)
			if err != nil {
				closeNew()
				return err
			}
			publishers = append(publishers, publisher)
			allocated := publisher.HostPort()
			if allocated < 1 || allocated > 65535 {
				closeNew()
				return fail(500, "port forwarder did not return an effective host port")
			}
			effective[spec] = append(effective[spec], PortBinding{HostIP: hostIP, HostPort: strconv.Itoa(allocated)})
		}
	}
	// Persist the effective allocation before reporting success. The user's
	// requested HostConfig.PortBindings (including an empty HostPort) remains
	// unchanged, as with Docker's create-then-publish semantics.
	c.PublishedPorts = effective
	if err := e.updateRecord(ctx, record, c); err != nil {
		closeNew()
		return err
	}
	e.pubMu.Lock()
	for _, old := range e.publishers[id] {
		_ = old.Close()
	}
	e.publishers[id] = publishers
	e.pubMu.Unlock()
	return nil
}

func (e *Engine) closePublishers(id string) {
	e.pubMu.Lock()
	publishers := e.publishers[id]
	delete(e.publishers, id)
	e.pubMu.Unlock()
	for _, publisher := range publishers {
		_ = publisher.Close()
	}
}

func (e *Engine) reconcile(ctx context.Context) error {
	records, err := e.records(ctx, "container")
	if err != nil {
		return err
	}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		pod, err := e.podFor(ctx, c)
		if err != nil {
			e.logf("reconcile container %s: %v", c.Name, err)
			continue
		}
		if c.AutoRemove {
			if pod == nil {
				if err := e.finishAutoRemove(ctx, nil, c.ID, c.StartGeneration); err != nil {
					e.logf("reconcile auto-remove %s: %v", c.Name, err)
				}
				continue
			}
			// Resume the watcher after a daemon restart. The record generation
			// and captured Pod UID keep it scoped to this start.
			go e.autoRemove(pod, c.ID, c.StartGeneration, c.kubeContainer())
		}
		if pod == nil || !e.stateFor(ctx, c, pod).Running {
			continue
		}
		if len(c.Config.HostConfig.PortBindings) > 0 {
			if err := e.publishContainerPorts(ctx, c.ID, pod); err != nil {
				return fmt.Errorf("restore published ports for %s: %w", c.Name, err)
			}
		}
		if c.DNSZoneID != "" {
			if err := e.syncDNSForContainer(ctx, c); err != nil {
				e.logf("restore DNS for %s: %v", c.Name, err)
			}
		}
	}
	return nil
}

func networkMembership(id string) string { return "dink.io/net-" + digest(id)[:20] }
func dnsZoneLabel(id string) string      { return "dink.io/dns-" + digest(id)[:20] }

func sortedKeys[V any](values map[string]V) []string {
	result := make([]string, 0, len(values))
	for key := range values {
		result = append(result, key)
	}
	sort.Strings(result)
	return result
}

func stringPtr(value string) *string { return &value }
func int64Ptr(value int64) *int64    { return &value }
