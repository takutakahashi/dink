package engine

import (
	"context"
	"fmt"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SlotName is independent of the root UID so a provisioner can enumerate
// resourceNames before starting dink. Never reuse scopes across tenants.
func SlotName(scope, kind string, index int) string {
	return fmt.Sprintf("dink-%s-%s-%d", digest(scope)[:24], kind, index)
}

// The ConfigMap itself is the durable slot claim. Keep looking after a hole:
// an existing identity may occupy a later slot. Create arbitrates races.
func (e *Engine) scanSlots(ctx context.Context, kind string) ([]core.ConfigMap, string, error) {
	var records []core.ConfigMap
	var free string
	maps := e.client.CoreV1().ConfigMaps(e.namespace)
	for i := 0; i < e.cfg.ReservedSlots; i++ {
		name := SlotName(e.scope, kind, i)
		item, err := maps.Get(ctx, name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			if free == "" {
				free = name
			}
			continue
		}
		if err != nil {
			return nil, "", err
		}
		if !e.owns(item, kind) {
			return nil, "", fail(409, "slot %s has a different owner", name)
		}
		records = append(records, *item)
	}
	return records, free, nil
}

func (e *Engine) resolveSlot(ctx context.Context, kind, identity string) (string, bool, error) {
	records, free, err := e.scanSlots(ctx, kind)
	if err != nil {
		return "", false, err
	}
	for _, record := range records {
		key := record.Data["name"]
		if kind == "dns" {
			key = record.Annotations["dink.io/dns-zone"]
		}
		if key == identity {
			return record.Name, true, nil
		}
	}
	if free == "" {
		return "", false, fail(409, "no free %s slots", kind)
	}
	return free, false, nil
}

func (e *Engine) podName(ctx context.Context, id string) (string, error) {
	if e.cfg.ReservedSlots == 0 {
		return e.metadata("pod", id).Name, nil
	}
	record, c, err := e.findContainer(ctx, id)
	if err != nil {
		return "", err
	}
	if c.ID != id {
		return "", fail(409, "container slot identity mismatch")
	}
	return record.Name, nil
}
