package engine

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func postVolumeCreate(t *testing.T, engine *Engine, name string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/volumes/create", strings.NewReader(`{"Name":"`+name+`"}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	return response
}

func TestMutationsRefuseRemovedInstanceRoot(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	engine.routes()

	// Control: the same route succeeds while the cached root is live.
	if response := postVolumeCreate(t, engine, "before-root-delete"); response.Code != http.StatusCreated {
		t.Fatalf("live-root volume create: status %d body %s", response.Code, response.Body.String())
	}

	if err := client.CoreV1().ConfigMaps(engine.namespace).Delete(context.Background(), engine.root.Name, meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	response := postVolumeCreate(t, engine, "after-root-delete")
	if response.Code != http.StatusConflict {
		t.Fatalf("mutation after root deletion: status %d body %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "restart the dink daemon") {
		t.Fatalf("mutation error does not explain recovery: %s", response.Body.String())
	}
	if _, err := engine.getRecord(context.Background(), "volume", "after-root-delete"); statusOf(err) != http.StatusNotFound {
		t.Fatalf("mutation created a record after root deletion: %v", err)
	}
}

func TestMutationsRefuseTerminatingInstanceRoot(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	engine.routes()

	root, err := client.CoreV1().ConfigMaps(engine.namespace).Get(context.Background(), engine.root.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	root.DeletionTimestamp = func() *meta.Time { value := meta.NewTime(time.Now().UTC()); return &value }()
	if _, err := client.CoreV1().ConfigMaps(engine.namespace).Update(context.Background(), root, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	response := postVolumeCreate(t, engine, "during-root-deletion")
	if response.Code != http.StatusConflict {
		t.Fatalf("mutation during root deletion: status %d body %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "being deleted") {
		t.Fatalf("mutation error does not mention deletion: %s", response.Body.String())
	}
	if _, err := engine.getRecord(context.Background(), "volume", "during-root-deletion"); statusOf(err) != http.StatusNotFound {
		t.Fatalf("mutation created a record during root deletion: %v", err)
	}
}

func TestMutationsRefuseRecreatedRootWithDifferentUID(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	engine.routes()
	if err := client.CoreV1().ConfigMaps(engine.namespace).Delete(context.Background(), engine.root.Name, meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	replacement := &core.ConfigMap{ObjectMeta: meta.ObjectMeta{
		Name: engine.root.Name, UID: types.UID("root-recreated"),
		Labels:      map[string]string{baseLabel: "true", kindLabel: "instance", scopeHashLabel: digest(engine.scope)[:16]},
		Annotations: map[string]string{"dink.io/scope": engine.scope},
	}}
	if _, err := client.CoreV1().ConfigMaps(engine.namespace).Create(context.Background(), replacement, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	response := postVolumeCreate(t, engine, "after-root-recreate")
	if response.Code != http.StatusConflict {
		t.Fatalf("mutation with recreated root: status %d body %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "different instance") {
		t.Fatalf("mutation error does not mention the UID change: %s", response.Body.String())
	}
	if _, err := engine.getRecord(context.Background(), "volume", "after-root-recreate"); statusOf(err) != http.StatusNotFound {
		t.Fatalf("mutation created a record against a recreated root: %v", err)
	}
}

func TestArchiveUploadChecksRootLivenessBeforeContainerLookup(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	engine.routes()
	if err := client.CoreV1().ConfigMaps(engine.namespace).Delete(context.Background(), engine.root.Name, meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodPut, "/containers/missing/archive?path=%2Fwork", bytes.NewReader(nil))
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("archive upload with removed root: status %d body %s", response.Code, response.Body.String())
	}
}
