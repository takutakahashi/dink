package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type VolumeCreateRequest struct {
	Name       string            `json:"Name"`
	Driver     string            `json:"Driver"`
	DriverOpts map[string]string `json:"DriverOpts"`
	Labels     map[string]string `json:"Labels"`
}

// volumePVCName is the single source of truth for the PVC backing a volume.
// Volume records and Pod volume sources must both use this name, so a workload
// can never reference a PVC that volume creation did not create.
func (e *Engine) volumePVCName(volumeName string) string {
	return e.metadata("volume", volumeName+"/pvc").Name
}

func (e *Engine) ensureVolume(ctx context.Context, name string, labels map[string]string) (VolumeRecord, error) {
	if name == "" {
		return VolumeRecord{}, fail(400, "volume name is required")
	}
	if strings.ContainsAny(name, "/\\\x00") || len(name) > 253 {
		return VolumeRecord{}, fail(400, "invalid volume name")
	}
	if record, err := e.getRecord(ctx, "volume", name); err == nil {
		var volume VolumeRecord
		if err := json.Unmarshal([]byte(record.Data["record"]), &volume); err != nil {
			return VolumeRecord{}, err
		}
		volume.PVCName = e.volumePVCName(volume.Name)
		if e.cfg.ReservedSlots > 0 {
			volume.PVCName = record.Name
		}
		if err := e.ensurePVC(ctx, volume); err != nil {
			return VolumeRecord{}, err
		}
		var stored VolumeRecord
		if json.Unmarshal([]byte(record.Data["record"]), &stored) == nil && stored.PVCName != volume.PVCName {
			if err := e.updateRecord(ctx, record, volume); err != nil {
				return VolumeRecord{}, err
			}
		}
		return volume, nil
	} else if statusOf(err) != 404 {
		return VolumeRecord{}, err
	}
	volume := VolumeRecord{
		Name: name, CreatedAt: time.Now().UTC(), Driver: "kubernetes", Mountpoint: "/var/lib/dink/volumes/" + name,
		Labels: labels, Options: map[string]string{}, PVCName: e.volumePVCName(name),
	}
	if e.cfg.ReservedSlots > 0 {
		slot, _, err := e.resolveSlot(ctx, "volume", name)
		if err != nil {
			return VolumeRecord{}, err
		}
		volume.PVCName = slot
	}
	if err := e.ensurePVC(ctx, volume); err != nil {
		return VolumeRecord{}, err
	}
	if _, err := e.store(ctx, "volume", name, volume); err != nil {
		return VolumeRecord{}, err
	}
	e.emit("volume", "create", name, map[string]string{"driver": "kubernetes"})
	return volume, nil
}

func (e *Engine) ensurePVC(ctx context.Context, volume VolumeRecord) error {
	name := volume.PVCName
	pvcs := e.client.CoreV1().PersistentVolumeClaims(e.namespace)
	existing, err := pvcs.Get(ctx, name, meta.GetOptions{})
	if err == nil {
		if !e.owns(existing, "volume") || (e.cfg.ReservedSlots > 0 && (existing.DeletionTimestamp != nil || existing.Annotations["dink.io/volume"] != volume.Name)) {
			return fail(409, "PVC name is occupied by an unowned object")
		}
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	quantity, err := resource.ParseQuantity(e.cfg.VolumeSize)
	if err != nil {
		return fail(500, "invalid configured volume size %q", e.cfg.VolumeSize)
	}
	object := &core.PersistentVolumeClaim{
		ObjectMeta: e.metadata("volume", volume.Name+"/pvc"),
		Spec: core.PersistentVolumeClaimSpec{
			AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce},
			Resources:   core.VolumeResourceRequirements{Requests: core.ResourceList{core.ResourceStorage: quantity}},
		},
	}
	object.Name = name
	if e.cfg.ReservedSlots > 0 {
		object.Annotations = map[string]string{"dink.io/volume": volume.Name}
	}
	_, err = pvcs.Create(ctx, object, meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		existing, getErr := pvcs.Get(ctx, name, meta.GetOptions{})
		if getErr != nil {
			return getErr
		}
		if !e.owns(existing, "volume") || (e.cfg.ReservedSlots > 0 && (existing.DeletionTimestamp != nil || existing.Annotations["dink.io/volume"] != volume.Name)) {
			return fail(409, "PVC name is occupied by an unowned object")
		}
		return nil
	}
	return err
}

func (e *Engine) findVolume(ctx context.Context, ref string) (*core.ConfigMap, VolumeRecord, error) {
	record, err := e.getRecord(ctx, "volume", ref)
	if err != nil {
		if statusOf(err) == 404 {
			return nil, VolumeRecord{}, fail(404, "No such volume: %s", ref)
		}
		return nil, VolumeRecord{}, err
	}
	var volume VolumeRecord
	if err := json.Unmarshal([]byte(record.Data["record"]), &volume); err != nil {
		return nil, VolumeRecord{}, err
	}
	// The PVC name is derived, never trusted from persisted state, so delete,
	// prune, and workload materialization cannot disagree with creation.
	volume.PVCName = e.volumePVCName(volume.Name)
	if e.cfg.ReservedSlots > 0 {
		volume.PVCName = record.Name
	}
	return record, volume, nil
}

func (e *Engine) createVolume(w http.ResponseWriter, r *http.Request) error {
	var request VolumeCreateRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if request.Name == "" {
		request.Name = newID()[:32]
	}
	if request.Driver != "" && request.Driver != "local" && request.Driver != "kubernetes" {
		return fail(400, "only the kubernetes/local volume driver is supported")
	}
	volume, err := e.ensureVolume(r.Context(), request.Name, request.Labels)
	if err != nil {
		return err
	}
	jsonResponse(w, 201, object{"Name": volume.Name, "Driver": "kubernetes", "Mountpoint": volume.Mountpoint, "Labels": volume.Labels, "Scope": "local", "Options": volume.Options})
	return nil
}

func (e *Engine) listVolumes(w http.ResponseWriter, r *http.Request) error {
	filters, err := parseFilters(r)
	if err != nil {
		return err
	}
	records, err := e.records(r.Context(), "volume")
	if err != nil {
		return err
	}
	result := []object{}
	for i := range records {
		var volume VolumeRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &volume); err != nil {
			return err
		}
		if !matchesLabels(volume.Labels, filters["label"]) ||
			!matchesAny(filters["name"], func(value string) bool { return strings.Contains(volume.Name, value) }) ||
			!matchesAny(filters["driver"], func(value string) bool { return value == volume.Driver }) {
			continue
		}
		result = append(result, object{"Name": volume.Name, "Driver": volume.Driver, "Mountpoint": volume.Mountpoint,
			"CreatedAt": volume.CreatedAt.UTC().Format(time.RFC3339Nano), "Labels": volume.Labels, "Scope": "local",
			"Options": volume.Options, "Status": object{"State": "ready"}})
	}
	jsonResponse(w, 200, object{"Volumes": result, "Warnings": []string{}})
	return nil
}

func (e *Engine) inspectVolume(w http.ResponseWriter, r *http.Request) error {
	_, volume, err := e.findVolume(r.Context(), r.PathValue("name"))
	if err != nil {
		return err
	}
	jsonResponse(w, 200, object{"Name": volume.Name, "Driver": volume.Driver, "Mountpoint": volume.Mountpoint,
		"CreatedAt": volume.CreatedAt.UTC().Format(time.RFC3339Nano), "Labels": volume.Labels, "Scope": "local",
		"Options": volume.Options, "Status": object{"State": "ready"}})
	return nil
}

func (e *Engine) deleteVolume(w http.ResponseWriter, r *http.Request) error {
	record, volume, err := e.findVolume(r.Context(), r.PathValue("name"))
	if err != nil {
		return err
	}
	used, err := e.volumeInUse(r.Context(), volume.Name)
	if err != nil {
		return err
	}
	if used && !queryTrue(r, "force") {
		return fail(409, "remove %s: volume is in use", volume.Name)
	}
	pvc, err := e.client.CoreV1().PersistentVolumeClaims(e.namespace).Get(r.Context(), volume.PVCName, meta.GetOptions{})
	if err == nil {
		if !e.owns(pvc, "volume") {
			return fail(409, "refusing to delete an unowned PVC")
		}
		if err := e.client.CoreV1().PersistentVolumeClaims(e.namespace).Delete(r.Context(), pvc.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &pvc.UID}}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	if err := e.removeRecord(r.Context(), record); err != nil {
		return err
	}
	e.emit("volume", "destroy", volume.Name, map[string]string{"driver": volume.Driver})
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (e *Engine) volumeInUse(ctx context.Context, name string) (bool, error) {
	records, err := e.records(ctx, "container")
	if err != nil {
		return false, err
	}
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		for _, bind := range c.Config.HostConfig.Binds {
			mount, _ := parseBind(bind)
			if mount.Source == name {
				return true, nil
			}
		}
		for _, mount := range c.Config.HostConfig.Mounts {
			if mount.Source == name {
				return true, nil
			}
		}
	}
	return false, nil
}

func (e *Engine) pruneVolumes(w http.ResponseWriter, r *http.Request) error {
	filters, err := parseFilters(r)
	if err != nil {
		return err
	}
	records, err := e.records(r.Context(), "volume")
	if err != nil {
		return err
	}
	deleted := []string{}
	for i := range records {
		var volume VolumeRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &volume); err != nil {
			continue
		}
		if !matchesLabels(volume.Labels, filters["label"]) {
			continue
		}
		used, err := e.volumeInUse(r.Context(), volume.Name)
		if err != nil {
			return err
		}
		if used {
			continue
		}
		pvc, err := e.client.CoreV1().PersistentVolumeClaims(e.namespace).Get(r.Context(), volume.PVCName, meta.GetOptions{})
		if err == nil {
			if !e.owns(pvc, "volume") {
				return fail(409, "refusing to delete an unowned PVC")
			}
			if err := e.client.CoreV1().PersistentVolumeClaims(e.namespace).Delete(r.Context(), pvc.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &pvc.UID}}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		if err := e.removeRecord(r.Context(), &records[i]); err != nil {
			return err
		}
		deleted = append(deleted, volume.Name)
	}
	jsonResponse(w, 200, object{"VolumesDeleted": deleted, "SpaceReclaimed": 0})
	return nil
}

func (e *Engine) volumeRoutes() {
	e.handle("POST /volumes/create", true, e.createVolume)
	e.handle("GET /volumes", false, e.listVolumes)
	e.handle("GET /volumes/{name}", false, e.inspectVolume)
	e.handle("PUT /volumes/{name}", true, func(w http.ResponseWriter, r *http.Request) error {
		// Docker's volume update only applies to Swarm cluster volumes and
		// checks the cluster role before the volume name. dink has no Swarm
		// backend, so report the same unavailable state instead of the generic
		// unsupported-endpoint response.
		return fail(503, "volume update only valid for cluster volumes, but swarm is unavailable")
	})
	e.handle("DELETE /volumes/{name}", true, e.deleteVolume)
	e.handle("POST /volumes/prune", true, e.pruneVolumes)
}
