package engine

import (
	"errors"
	rbac "k8s.io/api/rbac/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SlotRole requires admission checks for top-level creates and all workload
// references. Kubernetes RBAC cannot constrain top-level create by name.
func SlotRole(namespace, scope string, count int) (*rbac.Role, error) {
	if namespace == "" || scope == "" || count < 1 || count > 256 {
		return nil, errors.New("provide namespace, scope and 1..256 reserved slots")
	}
	root := generatedName("instance", scope)
	role := &rbac.Role{TypeMeta: meta.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"}, ObjectMeta: meta.ObjectMeta{Name: root, Namespace: namespace}}
	names := func(kinds ...string) []string {
		var result []string
		for _, kind := range kinds {
			for i := 0; i < count; i++ {
				result = append(result, SlotName(scope, kind, i))
			}
		}
		return result
	}
	add := func(group string, resources, objects []string, verbs ...string) {
		role.Rules = append(role.Rules, rbac.PolicyRule{APIGroups: []string{group}, Resources: resources, ResourceNames: objects, Verbs: verbs})
	}
	add("", []string{"configmaps", "pods", "services", "persistentvolumeclaims"}, nil, "create")
	add("apps", []string{"deployments"}, nil, "create")
	add("networking.k8s.io", []string{"networkpolicies"}, nil, "create")
	add("", []string{"configmaps"}, []string{root}, "get")
	add("", []string{"configmaps"}, names("container", "image", "exec", "volume", "network", "dns"), "get", "update", "delete")
	pods := names("container")
	add("", []string{"pods"}, pods, "get", "delete")
	add("", []string{"pods/log"}, pods, "get")
	add("", []string{"pods/exec", "pods/attach", "pods/portforward"}, pods, "create")
	add("", []string{"persistentvolumeclaims"}, names("volume"), "get", "delete")
	add("", []string{"services"}, names("dns"), "get", "update", "delete")
	add("apps", []string{"deployments"}, names("dns"), "get", "update", "delete")
	add("networking.k8s.io", []string{"networkpolicies"}, append(names("network", "dns"), SlotName(scope, "bridge", 0)), "get", "update", "delete")
	return role, nil
}
