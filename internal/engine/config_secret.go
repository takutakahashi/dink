package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type ConfigCreateRequest struct {
	Name   string            `json:"Name"`
	Data   string            `json:"Data"`
	Labels map[string]string `json:"Labels"`
}

type SecretCreateRequest struct {
	Name   string            `json:"Name"`
	Data   string            `json:"Data"`
	Labels map[string]string `json:"Labels"`
	Driver struct {
		Name    string            `json:"Name"`
		Options map[string]string `json:"Options"`
	} `json:"Driver"`
}

type ConfigSecretRecord struct {
	ID        string            `json:"ID"`
	Name      string            `json:"Name"`
	CreatedAt time.Time         `json:"CreatedAt"`
	UpdatedAt time.Time         `json:"UpdatedAt"`
	Version   uint64            `json:"Version"`
	Labels    map[string]string `json:"Labels,omitempty"`
	Data      []byte            `json:"-"`
}

// ConfigSecretUpdateRequest accepts Docker's ConfigSpec/SecretSpec shape for
// updates. The create-only payload is immutable, so Data/Templating/Driver may
// echo the current value but cannot change it; only Labels are updated. Data is
// a pointer so an omitted field can be distinguished from an explicitly empty
// value, and Templating is kept raw to detect a non-empty value.
type ConfigSecretUpdateRequest struct {
	Name       string            `json:"Name"`
	Data       *string           `json:"Data"`
	Labels     map[string]string `json:"Labels"`
	Templating json.RawMessage   `json:"Templating"`
	Driver     struct {
		Name    string            `json:"Name"`
		Options map[string]string `json:"Options"`
	} `json:"Driver"`
}

func (e *Engine) createConfig(w http.ResponseWriter, r *http.Request) error {
	if e.cfg.ReservedSlots > 0 {
		return fail(501, "reserved slots do not support standalone configs or secrets")
	}
	var request ConfigCreateRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if request.Name == "" {
		return fail(400, "config name is required")
	}
	data, err := base64.StdEncoding.DecodeString(request.Data)
	if err != nil {
		return fail(400, "config data must be base64 encoded")
	}
	record := ConfigSecretRecord{ID: newID(), Name: request.Name, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(), Labels: request.Labels}
	if _, _, err := e.findConfigSecret(r.Context(), "config", request.Name); err == nil {
		return fail(409, "config %s already exists", request.Name)
	} else if statusOf(err) != 404 {
		return err
	}
	store := &core.ConfigMap{ObjectMeta: e.metadata("config", record.ID+"/data"), Data: map[string]string{"data": string(data)}}
	if _, err := e.client.CoreV1().ConfigMaps(e.namespace).Create(r.Context(), store, meta.CreateOptions{}); err != nil {
		return err
	}
	if _, err := e.store(r.Context(), "config", record.Name, record); err != nil {
		return err
	}
	jsonResponse(w, 201, object{"ID": record.ID})
	return nil
}

func (e *Engine) createSecret(w http.ResponseWriter, r *http.Request) error {
	if e.cfg.ReservedSlots > 0 {
		return fail(501, "reserved slots do not support standalone configs or secrets")
	}
	var request SecretCreateRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if request.Name == "" {
		return fail(400, "secret name is required")
	}
	if request.Driver.Name != "" && request.Driver.Name != "file" {
		return fail(400, "only the file secret driver is supported")
	}
	data, err := base64.StdEncoding.DecodeString(request.Data)
	if err != nil {
		return fail(400, "secret data must be base64 encoded")
	}
	record := ConfigSecretRecord{ID: newID(), Name: request.Name, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(), Labels: request.Labels}
	if _, _, err := e.findConfigSecret(r.Context(), "secret", request.Name); err == nil {
		return fail(409, "secret %s already exists", request.Name)
	} else if statusOf(err) != 404 {
		return err
	}
	store := &core.Secret{ObjectMeta: e.metadata("secret", record.ID+"/data"), Data: map[string][]byte{"data": data}}
	if _, err := e.client.CoreV1().Secrets(e.namespace).Create(r.Context(), store, meta.CreateOptions{}); err != nil {
		return err
	}
	if _, err := e.store(r.Context(), "secret", record.Name, record); err != nil {
		return err
	}
	jsonResponse(w, 201, object{"ID": record.ID})
	return nil
}

func (e *Engine) findConfigSecret(ctx context.Context, kind, ref string) (*core.ConfigMap, ConfigSecretRecord, error) {
	records, err := e.records(ctx, kind)
	if err != nil {
		return nil, ConfigSecretRecord{}, err
	}
	for i := range records {
		var record ConfigSecretRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &record); err != nil {
			return nil, ConfigSecretRecord{}, err
		}
		if record.ID == ref || record.Name == ref {
			return &records[i], record, nil
		}
	}
	return nil, ConfigSecretRecord{}, fail(404, "No such %s: %s", kind, ref)
}

func (e *Engine) listConfigs(w http.ResponseWriter, r *http.Request) error {
	return e.listConfigSecret(w, r, "config")
}

func (e *Engine) listSecrets(w http.ResponseWriter, r *http.Request) error {
	return e.listConfigSecret(w, r, "secret")
}

func (e *Engine) listConfigSecret(w http.ResponseWriter, r *http.Request, kind string) error {
	filters, err := parseFilters(r)
	if err != nil {
		return err
	}
	records, err := e.records(r.Context(), kind)
	if err != nil {
		return err
	}
	result := []object{}
	for i := range records {
		var record ConfigSecretRecord
		if err := json.Unmarshal([]byte(records[i].Data["record"]), &record); err != nil {
			return err
		}
		if !matchesLabels(record.Labels, filters["label"]) || !matchesAny(filters["name"], func(value string) bool { return value == record.Name }) {
			continue
		}
		result = append(result, object{"ID": record.ID, "Version": object{"Index": record.Version}, "CreatedAt": record.CreatedAt, "UpdatedAt": record.UpdatedAt,
			"Spec": object{"Name": record.Name, "Labels": record.Labels}})
	}
	jsonResponse(w, 200, result)
	return nil
}

func (e *Engine) inspectConfig(w http.ResponseWriter, r *http.Request) error {
	_, record, err := e.findConfigSecret(r.Context(), "config", r.PathValue("id"))
	if err != nil {
		return err
	}
	store, err := e.client.CoreV1().ConfigMaps(e.namespace).Get(r.Context(), e.metadata("config", record.ID+"/data").Name, meta.GetOptions{})
	if err != nil {
		return err
	}
	if !e.owns(store, "config") {
		return fail(409, "config data is not owned by this dink instance")
	}
	jsonResponse(w, 200, object{"ID": record.ID, "Version": object{"Index": record.Version}, "CreatedAt": record.CreatedAt, "UpdatedAt": record.UpdatedAt,
		"Spec": object{"Name": record.Name, "Labels": record.Labels, "Data": base64.StdEncoding.EncodeToString([]byte(store.Data["data"])), "Templating": object{}}})
	return nil
}

func (e *Engine) inspectSecret(w http.ResponseWriter, r *http.Request) error {
	_, record, err := e.findConfigSecret(r.Context(), "secret", r.PathValue("id"))
	if err != nil {
		return err
	}
	store, err := e.client.CoreV1().Secrets(e.namespace).Get(r.Context(), e.metadata("secret", record.ID+"/data").Name, meta.GetOptions{})
	if err != nil {
		return err
	}
	if !e.owns(store, "secret") {
		return fail(409, "secret data is not owned by this dink instance")
	}
	jsonResponse(w, 200, object{"ID": record.ID, "Version": object{"Index": record.Version}, "CreatedAt": record.CreatedAt, "UpdatedAt": record.UpdatedAt,
		"Spec": object{"Name": record.Name, "Labels": record.Labels, "Driver": object{"Name": "file", "Options": object{}}}})
	return nil
}

// updateConfigVersion implements Docker's versioned config/secret update. The
// object ID and name are stable and only Labels may change: the create-only
// payload (config Data/Templating, secret Data) is immutable, and a request may
// echo the current bytes but not alter them. The monotonic Version.Index is
// bumped only after the backing object passes the ownership check. The current
// version is supplied through the required ?version query parameter.
func (e *Engine) updateConfigVersion(w http.ResponseWriter, r *http.Request, kind string) error {
	record, current, err := e.findConfigSecret(r.Context(), kind, r.PathValue("id"))
	if err != nil {
		return err
	}
	var request ConfigSecretUpdateRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	expected := r.URL.Query().Get("version")
	if expected == "" {
		return fail(400, "%s version is required", kind)
	}
	parsed, err := strconv.ParseUint(expected, 10, 64)
	if err != nil {
		return fail(400, "invalid %s version", kind)
	}
	if parsed != current.Version {
		return fail(400, "update out of sequence")
	}
	if request.Name != "" && request.Name != current.Name {
		return fail(400, "renaming %ss is not supported", kind)
	}
	if len(request.Templating) > 0 && string(request.Templating) != "{}" && string(request.Templating) != "null" {
		return fail(400, "%s templating is immutable", kind)
	}
	if kind == "secret" && request.Driver.Name != "" && request.Driver.Name != "file" {
		return fail(400, "only the file secret driver is supported")
	}
	var provided []byte
	if request.Data != nil {
		decoded, err := base64.StdEncoding.DecodeString(*request.Data)
		if err != nil {
			return fail(400, "%s data must be base64 encoded", kind)
		}
		provided = decoded
	}
	if kind == "config" {
		store, err := e.client.CoreV1().ConfigMaps(e.namespace).Get(r.Context(), e.metadata("config", current.ID+"/data").Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return fail(404, "config data for %s is no longer available", current.Name)
		}
		if err != nil {
			return err
		}
		if !e.owns(store, "config") {
			return fail(409, "config data is not owned by this dink instance")
		}
		if request.Data != nil && string(provided) != store.Data["data"] {
			return fail(400, "config data is immutable")
		}
	} else {
		store, err := e.client.CoreV1().Secrets(e.namespace).Get(r.Context(), e.metadata("secret", current.ID+"/data").Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return fail(404, "secret data for %s is no longer available", current.Name)
		}
		if err != nil {
			return err
		}
		if !e.owns(store, "secret") {
			return fail(409, "secret data is not owned by this dink instance")
		}
		if request.Data != nil && string(provided) != string(store.Data["data"]) {
			return fail(400, "secret data is immutable")
		}
	}
	current.Labels = request.Labels
	current.UpdatedAt = time.Now().UTC()
	current.Version++
	if err := e.updateRecord(r.Context(), record, current); err != nil {
		return err
	}
	jsonResponse(w, 200, object{"ID": current.ID, "Warnings": []string{}})
	return nil
}

func (e *Engine) updateConfig(w http.ResponseWriter, r *http.Request) error {
	return e.updateConfigVersion(w, r, "config")
}

func (e *Engine) updateSecret(w http.ResponseWriter, r *http.Request) error {
	return e.updateConfigVersion(w, r, "secret")
}

func (e *Engine) deleteConfig(w http.ResponseWriter, r *http.Request) error {
	return e.deleteConfigSecret(w, r, "config")
}

func (e *Engine) deleteSecret(w http.ResponseWriter, r *http.Request) error {
	return e.deleteConfigSecret(w, r, "secret")
}

func (e *Engine) deleteConfigSecret(w http.ResponseWriter, r *http.Request, kind string) error {
	record, object, err := e.findConfigSecret(r.Context(), kind, r.PathValue("id"))
	if err != nil {
		return err
	}
	var store *core.Secret
	if kind == "config" {
		value, err := e.client.CoreV1().ConfigMaps(e.namespace).Get(r.Context(), e.metadata("config", object.ID+"/data").Name, meta.GetOptions{})
		if err == nil {
			if !e.owns(value, "config") {
				return fail(409, "refusing to delete unowned config data")
			}
			if err := e.client.CoreV1().ConfigMaps(e.namespace).Delete(r.Context(), value.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &value.UID}}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	} else {
		store, err = e.client.CoreV1().Secrets(e.namespace).Get(r.Context(), e.metadata("secret", object.ID+"/data").Name, meta.GetOptions{})
		if err == nil {
			if !e.owns(store, "secret") {
				return fail(409, "refusing to delete unowned secret data")
			}
			if err := e.client.CoreV1().Secrets(e.namespace).Delete(r.Context(), store.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &store.UID}}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return e.removeRecord(r.Context(), record)
}

func (e *Engine) configSecretRoutes() {
	e.handle("POST /configs/create", true, e.createConfig)
	e.handle("GET /configs", false, e.listConfigs)
	e.handle("GET /configs/{id}", false, e.inspectConfig)
	e.handle("GET /configs/{id}/json", false, e.inspectConfig)
	e.handle("POST /configs/{id}/update", true, e.updateConfig)
	e.handle("DELETE /configs/{id}", true, e.deleteConfig)
	e.handle("POST /secrets/create", true, e.createSecret)
	e.handle("GET /secrets", false, e.listSecrets)
	e.handle("GET /secrets/{id}", false, e.inspectSecret)
	e.handle("GET /secrets/{id}/json", false, e.inspectSecret)
	e.handle("POST /secrets/{id}/update", true, e.updateSecret)
	e.handle("DELETE /secrets/{id}", true, e.deleteSecret)
}
