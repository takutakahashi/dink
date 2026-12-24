package engine

import (
	"context"
	"encoding/json"
	"sort"
)

func (e *Engine) syncDNSForContainer(ctx context.Context, c ContainerRecord) error {
	if len(c.Networks) == 0 {
		return nil
	}
	return e.syncDNSIntersectingZones(ctx, c.Networks)
}

func (e *Engine) syncDNSAfterRemoval(ctx context.Context, c ContainerRecord) error {
	if len(c.Networks) == 0 {
		return nil
	}
	return e.syncDNSIntersectingZones(ctx, c.Networks)
}

func (e *Engine) syncDNSIntersectingZones(ctx context.Context, networks []networkAttachment) error {
	changed := map[string]bool{}
	for _, network := range networks {
		changed[network.ID] = true
	}
	zones := map[string]DNSZone{}
	records, err := e.records(ctx, "container")
	if err != nil {
		return err
	}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil || len(c.Networks) == 0 {
			continue
		}
		zone := e.dnsZone(c.Networks)
		zones[zone.ID] = zone
	}
	// Also reconcile a zone that currently has no persisted container (for
	// example during remove-after-stop) when it intersects the changed set.
	current := e.dnsZone(networks)
	zones[current.ID] = current
	for _, zone := range zones {
		intersects := false
		for _, id := range zone.NetworkIDs {
			if changed[id] {
				intersects = true
				break
			}
		}
		if intersects {
			if err := e.syncDNSZone(ctx, zone); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) syncDNSZone(ctx context.Context, zone DNSZone) error {
	entries := []DNSEntry{}
	records, err := e.records(ctx, "container")
	if err != nil {
		return err
	}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		if len(c.Networks) == 0 {
			continue
		}
		shared := map[string]networkAttachment{}
		for _, network := range c.Networks {
			for _, id := range zone.NetworkIDs {
				if network.ID == id {
					shared[id] = network
				}
			}
		}
		if len(shared) == 0 {
			continue
		}
		pod, err := e.pod(ctx, c.ID)
		if err != nil {
			return err
		}
		if pod == nil || pod.Status.PodIP == "" {
			continue
		}
		for _, network := range shared {
			names := []string{c.Name, c.Config.Hostname}
			names = append(names, network.Aliases...)
			names = uniqueStrings(names)
			if len(names) > 0 {
				entries = append(entries, DNSEntry{IP: pod.Status.PodIP, Names: names})
			}
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].IP == entries[j].IP {
			return entries[i].Names[0] < entries[j].Names[0]
		}
		return entries[i].IP < entries[j].IP
	})
	return e.dns.Sync(ctx, zone, entries)
}

func networkNames(c ContainerRecord) []string {
	names := make([]string, 0, len(c.Networks))
	for _, network := range c.Networks {
		names = append(names, network.Name)
	}
	sort.Strings(names)
	return uniqueStrings(names)
}
