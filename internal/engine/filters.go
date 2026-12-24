package engine

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
)

type filterSet map[string][]string

func parseFilters(r *http.Request) (filterSet, error) {
	raw := r.URL.Query().Get("filters")
	if raw == "" {
		return filterSet{}, nil
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, fail(400, "invalid filters: %v", err)
	}
	result := filterSet{}
	for key, value := range decoded {
		var list []string
		if err := json.Unmarshal(value, &list); err == nil {
			result[key] = list
			continue
		}
		var set map[string]bool
		if err := json.Unmarshal(value, &set); err != nil {
			return nil, fail(400, "invalid filter value for %s", key)
		}
		for item, enabled := range set {
			if enabled {
				result[key] = append(result[key], item)
			}
		}
	}
	return result, nil
}

func matchesAny(filters []string, match func(string) bool) bool {
	if len(filters) == 0 {
		return true
	}
	for _, value := range filters {
		if match(value) {
			return true
		}
	}
	return false
}

func matchesLabels(labels map[string]string, filters []string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, filter := range filters {
		key, expected, hasValue := strings.Cut(filter, "=")
		actual, exists := labels[key]
		if !exists {
			return false
		}
		if hasValue && actual != expected {
			return false
		}
	}
	return true
}

func filterContainsAll(filters []string, values ...string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, filter := range filters {
		matched := false
		for _, value := range values {
			if strings.Contains(value, filter) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// matchEvent mirrors the Docker daemon's event filter: type and event are
// exact unless the caller asked for one of the fuzzy actions the CLI emits
// (health_status, exec_create, exec_start), scope is exact, object filters
// match the actor ID or name by prefix, image matching also strips tags, and
// repeated label values must all match the event attributes. Unknown filter
// keys are ignored, as they are by the Docker daemon.
func matchEvent(event Event, filters filterSet) bool {
	if len(filters) == 0 {
		return true
	}
	if !matchesExact(filters["type"], event.Type) {
		return false
	}
	if !matchEventAction(filters["event"], event.Action) {
		return false
	}
	if !matchesExact(filters["scope"], event.Scope) {
		return false
	}
	for _, key := range []string{"container", "daemon", "plugin", "volume", "network", "node", "service", "secret", "config"} {
		if !matchEventObject(filters[key], event) {
			return false
		}
	}
	if !matchEventImage(filters["image"], event) {
		return false
	}
	return matchesLabels(event.Actor.Attributes, filters["label"])
}

func matchesExact(filters []string, source string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, value := range filters {
		if value == source {
			return true
		}
	}
	return false
}

func matchesPrefix(filters []string, source string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, value := range filters {
		if strings.HasPrefix(source, value) {
			return true
		}
	}
	return false
}

func matchEventAction(filters []string, action string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, value := range filters {
		switch value {
		case "health_status", "exec_create", "exec_start":
			return matchesPrefix(filters, action)
		}
	}
	return matchesExact(filters, action)
}

func matchEventObject(filters []string, event Event) bool {
	if len(filters) == 0 {
		return true
	}
	return matchesPrefix(filters, event.Actor.ID) || matchesPrefix(filters, event.Actor.Attributes["name"])
}

func matchEventImage(filters []string, event Event) bool {
	if len(filters) == 0 {
		return true
	}
	nameAttribute := "image"
	if event.Type == "image" {
		nameAttribute = "name"
	}
	imageName := event.Actor.Attributes[nameAttribute]
	for _, value := range filters {
		switch value {
		case event.Actor.ID, imageName, stripImageTag(event.Actor.ID), stripImageTag(imageName):
			return true
		}
	}
	return false
}

// stripImageTag returns the familiar repository name so an image filter such
// as "busybox" matches an event recorded as
// index.docker.io/library/busybox:1.37, like Docker's reference parsing does.
func stripImageTag(value string) string {
	if value == "" {
		return value
	}
	ref, err := name.ParseReference(value)
	if err != nil {
		return value
	}
	repository := ref.Context()
	if repository.RegistryStr() == name.DefaultRegistry {
		return strings.TrimPrefix(repository.RepositoryStr(), "library/")
	}
	return repository.Name()
}
