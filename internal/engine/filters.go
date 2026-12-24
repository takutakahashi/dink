package engine

import (
	"encoding/json"
	"net/http"
	"strings"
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
