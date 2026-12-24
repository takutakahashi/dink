package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
)

type NetworkCreateRequest struct {
	Name           string            `json:"Name"`
	CheckDuplicate bool              `json:"CheckDuplicate"`
	Driver         string            `json:"Driver"`
	Internal       bool              `json:"Internal"`
	Attachable     bool              `json:"Attachable"`
	Ingress        bool              `json:"Ingress"`
	IPAM           json.RawMessage   `json:"IPAM"`
	EnableIPv6     bool              `json:"EnableIPv6"`
	Options        map[string]string `json:"Options"`
	Labels         map[string]string `json:"Labels"`
}

func (e *Engine) findNetwork(ctx context.Context, ref string) (*core.ConfigMap, NetworkRecord, error) {
	records, err := e.records(ctx, "network")
	if err != nil {
		return nil, NetworkRecord{}, err
	}
	ref = strings.TrimPrefix(ref, "/")
	var match *core.ConfigMap
	var result NetworkRecord
	for i := range records {
		record := &records[i]
		var network NetworkRecord
		if err := json.Unmarshal([]byte(record.Data["record"]), &network); err != nil {
			return nil, NetworkRecord{}, fmt.Errorf("decode network record %s: %w", record.Name, err)
		}
		if network.ID == ref || network.Name == ref {
			return record, network, nil
		}
		if ref != "" && strings.HasPrefix(network.ID, ref) {
			if match != nil {
				return nil, NetworkRecord{}, fail(409, "ambiguous network prefix: %s", ref)
			}
			match, result = record, network
		}
	}
	if match == nil {
		return nil, NetworkRecord{}, fail(404, "network %s not found", ref)
	}
	return match, result, nil
}

func (e *Engine) createNetwork(w http.ResponseWriter, r *http.Request) error {
	var request NetworkCreateRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if request.Name == "" || strings.ContainsAny(request.Name, "/\\\x00") || len(request.Name) > 128 {
		return fail(400, "network name is required and must not contain path separators")
	}
	if request.Driver != "" && request.Driver != "bridge" && request.Driver != "overlay" {
		return fail(400, "only the bridge network driver is supported")
	}
	if request.Ingress || request.EnableIPv6 {
		return fail(400, "ingress and IPv6 networks are not supported")
	}
	if _, _, err := e.findNetwork(r.Context(), request.Name); err == nil {
		return fail(409, "network with name %s already exists", request.Name)
	} else if statusOf(err) != 404 {
		return err
	}
	record := NetworkRecord{
		ID: newID(), Name: request.Name, Created: time.Now().UTC(), Driver: "bridge", Scope: "local",
		Internal: request.Internal, Attachable: request.Attachable, Labels: request.Labels,
	}
	if _, err := e.store(r.Context(), "network", record.Name, record); err != nil {
		return err
	}
	if err := e.ensureNetworkPolicy(r.Context(), record); err != nil {
		if stored, _, findErr := e.findNetwork(r.Context(), record.Name); findErr == nil {
			_ = e.removeRecord(r.Context(), stored)
		}
		return err
	}
	e.emit("network", "create", record.ID, map[string]string{"name": record.Name, "type": "bridge"})
	jsonResponse(w, 201, object{"Id": record.ID, "Warning": ""})
	return nil
}

func (e *Engine) listNetworks(w http.ResponseWriter, r *http.Request) error {
	filters, err := parseFilters(r)
	if err != nil {
		return err
	}
	records, err := e.records(r.Context(), "network")
	if err != nil {
		return err
	}
	result := []object{}
	for i := range records {
		var network NetworkRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &network); err != nil {
			return err
		}
		if !matchesLabels(network.Labels, filters["label"]) ||
			!matchesAny(filters["name"], func(value string) bool { return strings.Contains(network.Name, value) }) ||
			!matchesAny(filters["id"], func(value string) bool { return strings.HasPrefix(network.ID, value) }) ||
			!matchesAny(filters["driver"], func(value string) bool { return value == network.Driver }) {
			continue
		}
		result = append(result, object{
			"Name": network.Name, "Id": network.ID, "Created": network.Created.UTC().Format(time.RFC3339Nano),
			"Scope": network.Scope, "Driver": network.Driver, "EnableIPv6": false,
			"IPAM":     object{"Driver": "default", "Options": map[string]string{}, "Config": []object{}},
			"Internal": network.Internal, "Attachable": network.Attachable, "Ingress": false,
			"ConfigFrom": object{"Network": ""}, "ConfigOnly": false,
			"Containers": e.networkContainers(r.Context(), network.ID), "Options": map[string]string{}, "Labels": network.Labels,
		})
	}
	jsonResponse(w, 200, result)
	return nil
}

func (e *Engine) inspectNetwork(w http.ResponseWriter, r *http.Request) error {
	_, network, err := e.findNetwork(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	jsonResponse(w, 200, object{
		"Name": network.Name, "Id": network.ID, "Created": network.Created.UTC().Format(time.RFC3339Nano),
		"Scope": network.Scope, "Driver": network.Driver, "EnableIPv6": false,
		"IPAM":     object{"Driver": "default", "Options": map[string]string{}, "Config": []object{}},
		"Internal": network.Internal, "Attachable": network.Attachable, "Ingress": false,
		"ConfigFrom": object{"Network": ""}, "ConfigOnly": false,
		"Containers": e.networkContainers(r.Context(), network.ID), "Options": map[string]string{}, "Labels": network.Labels,
	})
	return nil
}

func (e *Engine) networkContainers(ctx context.Context, networkID string) map[string]object {
	result := map[string]object{}
	records, err := e.records(ctx, "container")
	if err != nil {
		return result
	}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		for _, network := range c.Networks {
			if network.ID != networkID {
				continue
			}
			pod, _ := e.pod(ctx, c.ID)
			ip := ""
			if pod != nil {
				ip = pod.Status.PodIP
			}
			result[c.ID] = object{"Name": c.Name, "EndpointID": digest(c.ID, networkID)[:16], "MacAddress": "", "IPv4Address": ip + "/32", "IPv6Address": ""}
		}
	}
	return result
}

func (e *Engine) deleteNetwork(w http.ResponseWriter, r *http.Request) error {
	record, network, err := e.findNetwork(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	if len(e.networkContainers(r.Context(), network.ID)) > 0 {
		return fail(409, "network %s has active endpoints", network.Name)
	}
	if err := e.ensureNetworkPolicyDelete(r.Context(), network); err != nil {
		return err
	}
	if err := e.removeRecord(r.Context(), record); err != nil {
		return err
	}
	e.emit("network", "destroy", network.ID, map[string]string{"name": network.Name, "type": "bridge"})
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (e *Engine) connectNetwork(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Container      string            `json:"Container"`
		EndpointConfig *EndpointSettings `json:"EndpointConfig"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	_, network, err := e.findNetwork(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	record, c, err := e.findContainer(r.Context(), request.Container)
	if err != nil {
		return err
	}
	for _, existing := range c.Networks {
		if existing.ID == network.ID {
			return fail(403, "endpoint with this network is already connected")
		}
	}
	pod, err := e.pod(r.Context(), c.ID)
	if err != nil {
		return err
	}
	if pod != nil {
		return fail(409, "Kubernetes does not support attaching networks to a running pod")
	}
	aliases := []string{}
	if request.EndpointConfig != nil {
		aliases = uniqueStrings(request.EndpointConfig.Aliases)
	}
	for _, alias := range aliases {
		if !validAlias(alias) {
			return fail(400, "invalid network alias %q", alias)
		}
	}
	c.Networks = append(c.Networks, networkAttachment{Name: network.Name, ID: network.ID, Aliases: aliases})
	if err := e.updateRecord(r.Context(), record, c); err != nil {
		return err
	}
	e.emit("network", "connect", network.ID, map[string]string{"container": c.ID, "name": network.Name})
	w.WriteHeader(http.StatusOK)
	return nil
}

func (e *Engine) disconnectNetwork(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Container string `json:"Container"`
		Force     bool   `json:"Force"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	_, network, err := e.findNetwork(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	record, c, err := e.findContainer(r.Context(), request.Container)
	if err != nil {
		return err
	}
	pod, err := e.pod(r.Context(), c.ID)
	if err != nil {
		return err
	}
	if pod != nil {
		return fail(409, "Kubernetes does not support detaching networks from a running pod")
	}
	kept := c.Networks[:0]
	for _, attachment := range c.Networks {
		if attachment.ID != network.ID {
			kept = append(kept, attachment)
		}
	}
	c.Networks = kept
	if err := e.updateRecord(r.Context(), record, c); err != nil {
		return err
	}
	e.emit("network", "disconnect", network.ID, map[string]string{"container": c.ID, "name": network.Name})
	w.WriteHeader(http.StatusOK)
	return nil
}

func (e *Engine) pruneNetworks(w http.ResponseWriter, r *http.Request) error {
	records, err := e.records(r.Context(), "network")
	if err != nil {
		return err
	}
	deleted := []string{}
	for i := range records {
		var network NetworkRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &network); err != nil {
			continue
		}
		if len(e.networkContainers(r.Context(), network.ID)) == 0 {
			if err := e.ensureNetworkPolicyDelete(r.Context(), network); err != nil {
				return err
			}
			if err := e.removeRecord(r.Context(), &records[i]); err != nil {
				return err
			}
			deleted = append(deleted, network.Name)
		}
	}
	jsonResponse(w, 200, object{"NetworksDeleted": deleted})
	return nil
}

func (e *Engine) networkRoutes() {
	e.handle("POST /networks/create", true, e.createNetwork)
	e.handle("GET /networks", false, e.listNetworks)
	e.handle("GET /networks/{id}", false, e.inspectNetwork)
	e.handle("DELETE /networks/{id}", true, e.deleteNetwork)
	e.handle("POST /networks/{id}/connect", true, e.connectNetwork)
	e.handle("POST /networks/{id}/disconnect", true, e.disconnectNetwork)
	e.handle("POST /networks/prune", true, e.pruneNetworks)
}
