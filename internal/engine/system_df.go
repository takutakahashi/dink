package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

// diskUsageKinds are the objects accepted by the API v1.53 GET /system/df
// "type" query parameter.
var diskUsageKinds = []string{"container", "image", "volume", "build-cache"}

// systemDF implements GET /system/df for the v1.53 response shape. That spec
// replaced the legacy LayersSize/Images/Containers/Volumes/BuildCache object
// with one *Usage object per resource type and added the repeatable "type"
// filter and "verbose" flag. The newer "docker system df" client only reads the
// *Usage objects, so emitting the legacy shape made every TOTAL read as zero.
//
// dink does not keep image layers, container writable layers, or a build cache
// on the daemon, so their local sizes are zero rather than the logical registry
// size. PVC-backed volume bytes are not exposed by the Kubernetes API here, so
// Docker's unknown-size sentinel (-1) is used instead of inventing a number.
// Counts (active and total) are still computed from the owned records.
func (e *Engine) systemDF(w http.ResponseWriter, r *http.Request) error {
	query := r.URL.Query()
	wanted := map[string]bool{}
	// The reference daemon reads the repeatable "type" form key, but the
	// generated Engine API docs render array parameters as "type[]", so accept
	// both spellings. Repeated values from either key are combined.
	requested := append(append([]string{}, query["type"]...), query["type[]"]...)
	if len(requested) > 0 {
		for _, kind := range requested {
			switch kind {
			case "container", "image", "volume", "build-cache":
			default:
				return fail(400, "unknown object type: %s", kind)
			}
			wanted[kind] = true
		}
	} else {
		for _, kind := range diskUsageKinds {
			wanted[kind] = true
		}
	}
	verbose, _ := strconv.ParseBool(query.Get("verbose"))

	containers, err := e.records(r.Context(), "container")
	if err != nil {
		return err
	}
	containerItems := make([]object, 0, len(containers))
	usedImages := map[string]bool{}
	var activeContainers int64
	for i := range containers {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(containers[i].Data["record"]), &c); err != nil {
			return err
		}
		pod, err := e.podFor(r.Context(), c)
		if err != nil {
			return err
		}
		state := e.stateFor(r.Context(), c, pod)
		usedImages[c.ImageID] = true
		// Paused containers are still running for accounting purposes; Docker
		// counts them as active while their processes are frozen.
		if state.Running {
			activeContainers++
		}
		containerItems = append(containerItems, object{
			"Id": c.ID, "Names": []string{"/" + c.Name}, "Image": c.Config.Image, "ImageID": c.ImageID,
			"Command": strings.Join(append(append([]string{}, c.Command...), c.Args...), " "),
			"Created": c.Created.Unix(), "State": state.Status, "Status": containerSummaryStatus(c, state),
			"SizeRw": 0, "SizeRootFs": 0, "Labels": c.Config.Labels,
			"Mounts": []object{}, "NetworkSettings": object{"Networks": networkSettingsSummary(c, pod)},
		})
	}

	response := object{}
	if wanted["container"] {
		response["ContainerUsage"] = diskUsage(verbose, activeContainers, int64(len(containerItems)), 0, containerItems)
	}

	if wanted["image"] {
		images, err := e.records(r.Context(), "image")
		if err != nil {
			return err
		}
		imageItems := make([]object, 0, len(images))
		var activeImages int64
		for i := range images {
			var image ImageRecord
			if err := json.Unmarshal([]byte(images[i].Data["record"]), &image); err != nil {
				return err
			}
			if usedImages[image.ID] {
				activeImages++
			}
			item := imageSummary(image)
			item["Size"] = 0
			item["VirtualSize"] = 0
			item["SharedSize"] = 0
			imageItems = append(imageItems, item)
		}
		response["ImageUsage"] = diskUsage(verbose, activeImages, int64(len(imageItems)), 0, imageItems)
	}

	if wanted["volume"] {
		volumes, err := e.records(r.Context(), "volume")
		if err != nil {
			return err
		}
		volumeItems := make([]object, 0, len(volumes))
		var activeVolumes int64
		for i := range volumes {
			var volume VolumeRecord
			if err := json.Unmarshal([]byte(volumes[i].Data["record"]), &volume); err != nil {
				return err
			}
			refs, err := e.volumeReferenceCount(r.Context(), volume.Name)
			if err != nil {
				return err
			}
			if refs > 0 {
				activeVolumes++
			}
			volumeItems = append(volumeItems, object{
				"Name": volume.Name, "Driver": volume.Driver, "Mountpoint": volume.Mountpoint,
				"CreatedAt": volume.CreatedAt, "Labels": volume.Labels, "Scope": "local", "Options": volume.Options,
				"Status": object{"State": "ready"}, "UsageData": object{"Size": int64(-1), "RefCount": refs},
			})
		}
		response["VolumeUsage"] = diskUsage(verbose, activeVolumes, int64(len(volumeItems)), 0, volumeItems)
	}

	if wanted["build-cache"] {
		// Builds execute on the managed BuildKit backend, not in a local build
		// cache owned by dink, so there is nothing with a local size to report.
		response["BuildCacheUsage"] = diskUsage(verbose, 0, 0, 0, []object{})
	}

	jsonResponse(w, 200, response)
	return nil
}

// diskUsage renders one *Usage object. Items are only included for verbose
// requests, matching the v1.53 "verbose" parameter; totals are always present.
func diskUsage(verbose bool, active, total, reclaimable int64, items []object) object {
	usage := object{
		"ActiveCount": active, "TotalCount": total,
		"Reclaimable": reclaimable, "TotalSize": int64(0),
	}
	if verbose {
		usage["Items"] = items
	}
	return usage
}

func (e *Engine) volumeReferenceCount(ctx context.Context, name string) (int, error) {
	records, err := e.records(ctx, "container")
	if err != nil {
		return 0, err
	}
	count := 0
	for i := range records {
		var c ContainerRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &c); err != nil {
			continue
		}
		used := false
		for _, bind := range c.Config.HostConfig.Binds {
			mount, _ := parseBind(bind)
			if mount.Source == name {
				used = true
				break
			}
		}
		if !used {
			for _, mount := range c.Config.HostConfig.Mounts {
				if mount.Source == name {
					used = true
					break
				}
			}
		}
		if used {
			count++
		}
	}
	return count, nil
}
