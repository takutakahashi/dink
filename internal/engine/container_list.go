package engine

import (
	"context"
	"regexp"
	"sort"
	"strconv"
	"strings"

	core "k8s.io/api/core/v1"
)

// dockerContainerStates are the state values Docker accepts in the `status`
// container-list filter. A status filter also implies all=true.
var dockerContainerStates = map[string]bool{
	"created": true, "running": true, "paused": true, "restarting": true,
	"removing": true, "exited": true, "dead": true,
}

var dockerHealthStates = map[string]bool{
	"none": true, "starting": true, "healthy": true, "unhealthy": true,
}

// acceptedListFilters mirrors the filter keys the Docker daemon accepts for
// GET /containers/json. Docker rejects unknown keys instead of ignoring them.
var acceptedListFilters = map[string]bool{
	"ancestor": true, "before": true, "exited": true, "id": true,
	"isolation": true, "label": true, "name": true, "status": true,
	"health": true, "since": true, "volume": true, "network": true,
	"is-task": true, "publish": true, "expose": true,
}

type containerListEntry struct {
	record ContainerRecord
	state  ContainerState
	pod    *core.Pod
}

// validateListFilters rejects unknown filter keys like the Docker daemon.
func validateListFilters(filters filterSet) error {
	for key := range filters {
		if !acceptedListFilters[key] {
			return fail(400, "invalid filter '%s'", key)
		}
	}
	return nil
}

type nameFilter struct {
	active   bool
	matchers []*regexp.Regexp
}

func compileNameFilters(values []string) nameFilter {
	filter := nameFilter{active: len(values) > 0}
	for _, value := range values {
		matcher, err := regexp.Compile(value)
		if err != nil {
			continue
		}
		filter.matchers = append(filter.matchers, matcher)
	}
	return filter
}

func (f nameFilter) match(name string) bool {
	if !f.active {
		return true
	}
	for _, matcher := range f.matchers {
		if matcher.MatchString(name) || matcher.MatchString("/"+name) {
			return true
		}
	}
	return false
}

func parseListLimit(raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fail(400, "invalid value for limit: %s", raw)
	}
	if limit < 0 {
		// Docker treats a non-positive limit as "no limit".
		return 0, nil
	}
	return limit, nil
}

func parseListExitCodes(values []string) ([]int, error) {
	codes := make([]int, 0, len(values))
	for _, value := range values {
		code, err := strconv.Atoi(value)
		if err != nil {
			return nil, fail(400, "invalid filter 'exited=%s'", value)
		}
		codes = append(codes, code)
	}
	return codes, nil
}

// parseListBoolFilter follows Docker's GetBoolOrDefault: true/false spellings
// may be combined, but a conflicting pair is an error.
func parseListBoolFilter(key string, values []string) (value bool, present bool, err error) {
	if len(values) == 0 {
		return false, false, nil
	}
	isFalse, isTrue := false, false
	for _, value := range values {
		switch value {
		case "0", "false":
			isFalse = true
		case "1", "true":
			isTrue = true
		default:
			return false, true, fail(400, "invalid filter '%s=%s': expected true or false", key, value)
		}
	}
	if isFalse == isTrue {
		return false, true, fail(400, "invalid filter '%s': conflicting values", key)
	}
	return isTrue, true, nil
}

// parseListPortFilter accepts `<port>[/<proto>]` and `<start>-<end>[/<proto>]`
// like Docker. A host address is not allowed.
func parseListPortFilter(key string, values []string) (map[string]bool, error) {
	if len(values) == 0 {
		return nil, nil
	}
	result := map[string]bool{}
	for _, value := range values {
		if strings.Contains(value, ":") {
			return nil, fail(400, "filter for '%s' should not contain ':': %s", key, value)
		}
		protocol, ports := "tcp", value
		if index := strings.LastIndex(ports, "/"); index >= 0 {
			protocol, ports = strings.ToLower(ports[index+1:]), ports[:index]
		}
		switch protocol {
		case "tcp", "udp", "sctp":
		default:
			return nil, fail(400, "invalid filter '%s=%s': invalid protocol", key, value)
		}
		start, end := ports, ports
		if index := strings.Index(ports, "-"); index >= 0 {
			start, end = ports[:index], ports[index+1:]
		}
		first, firstErr := strconv.Atoi(start)
		last, lastErr := strconv.Atoi(end)
		if firstErr != nil || lastErr != nil || first < 1 || last > 65535 || first > last {
			return nil, fail(400, "invalid filter '%s=%s': invalid port", key, value)
		}
		for port := first; port <= last; port++ {
			result[strconv.Itoa(port)+"/"+protocol] = true
		}
	}
	return result, nil
}

// resolveListReference resolves a since/before value by exact ID, ID prefix,
// or exact name, matching Docker's idOrNameFilter.
func (e *Engine) resolveListReference(ctx context.Context, values []string) (string, error) {
	id := ""
	for _, value := range values {
		_, container, err := e.findContainer(ctx, value)
		if err != nil {
			return "", err
		}
		id = container.ID
	}
	return id, nil
}

// resolveAncestors maps ancestor references to local image IDs. Docker logs and
// ignores references that do not resolve, which yields an empty match set.
// The recorded container image ID is a direct identity check; dink does not
// retain a local image parent graph, so ancestors reached only through a
// derived image are not matched.
func (e *Engine) resolveAncestors(ctx context.Context, values []string) (map[string]bool, error) {
	if len(values) == 0 {
		return nil, nil
	}
	result := map[string]bool{}
	for _, value := range values {
		image, err := e.findImage(ctx, value)
		if err != nil {
			if statusOf(err) == 404 || statusOf(err) == 409 {
				continue
			}
			return nil, err
		}
		result[image.ID] = true
	}
	return result, nil
}

func matchContainerExit(codes []int, state ContainerState) bool {
	if len(codes) == 0 {
		return true
	}
	if state.Status != "exited" && state.Status != "dead" {
		return false
	}
	for _, code := range codes {
		if int(state.ExitCode) == code {
			return true
		}
	}
	return false
}

func containerHealth(state ContainerState) string {
	if state.Health != nil && state.Health.Status != "" {
		return state.Health.Status
	}
	return "none"
}

func matchContainerAncestor(images map[string]bool, c ContainerRecord) bool {
	if images == nil {
		return true
	}
	if images[c.ImageID] {
		return true
	}
	trimmed := strings.TrimPrefix(c.ImageID, "sha256:")
	for id := range images {
		if strings.TrimPrefix(id, "sha256:") == trimmed {
			return true
		}
	}
	return false
}

func matchContainerNetwork(filters []string, c ContainerRecord) bool {
	for _, value := range filters {
		found := false
		for _, network := range c.Networks {
			if network.Name == value || (value != "" && strings.HasPrefix(network.ID, value)) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func containerMountNames(c ContainerRecord) map[string]bool {
	result := map[string]bool{}
	for _, mount := range c.Config.HostConfig.Mounts {
		if mount.Source != "" {
			result[mount.Source] = true
		}
		if mount.Target != "" {
			result[mount.Target] = true
		}
	}
	for _, bind := range c.Config.HostConfig.Binds {
		parts := strings.Split(bind, ":")
		if len(parts) >= 1 && parts[0] != "" {
			result[parts[0]] = true
		}
		if len(parts) >= 2 && parts[1] != "" {
			result[parts[1]] = true
		}
	}
	return result
}

func matchContainerVolumes(filters []string, c ContainerRecord) bool {
	if len(filters) == 0 {
		return true
	}
	names := containerMountNames(c)
	for _, value := range filters {
		if !names[value] {
			return false
		}
	}
	return true
}

func exposedPortKey(value string) (string, bool) {
	protocol, ports := "tcp", value
	if index := strings.LastIndex(ports, "/"); index >= 0 {
		protocol, ports = strings.ToLower(ports[index+1:]), ports[:index]
	}
	if _, err := strconv.Atoi(ports); err != nil {
		return "", false
	}
	return ports + "/" + protocol, true
}

// matchContainerPorts mirrors Docker's publish/expose filter: any published
// host port or any exposed container port satisfies either filter.
func matchContainerPorts(publish, expose map[string]bool, c ContainerRecord) bool {
	if len(publish) == 0 && len(expose) == 0 {
		return true
	}
	if len(expose) > 0 {
		for value := range c.Config.ExposedPorts {
			if key, ok := exposedPortKey(value); ok && expose[key] {
				return true
			}
		}
		for value := range c.Config.HostConfig.PortBindings {
			if key, ok := exposedPortKey(value); ok && expose[key] {
				return true
			}
		}
	}
	if len(publish) > 0 {
		for spec, bindings := range c.PublishedPorts {
			protocol := "tcp"
			if index := strings.LastIndex(spec, "/"); index >= 0 {
				protocol = strings.ToLower(spec[index+1:])
			}
			for _, binding := range bindings {
				if binding.HostPort != "" && publish[binding.HostPort+"/"+protocol] {
					return true
				}
			}
		}
	}
	return false
}

func sortContainerList(entries []containerListEntry) {
	// Docker returns the most recently created containers first.
	sort.SliceStable(entries, func(i, j int) bool {
		return entries[i].record.Created.After(entries[j].record.Created)
	})
}
