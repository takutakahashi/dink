package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRenameContainerChangesNameAndLookupWithoutChangingID(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	original := engine.testContainer(t, "container-rename-id", "rename-old", nil, "")
	engine.testContainer(t, "container-rename-occupied", "rename-occupied", nil, "")
	events := engine.subscribeEvents()
	defer engine.unsubscribeEvents(events)

	response := httptest.NewRecorder()
	engine.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/containers/rename-old/rename?name=rename-new", nil))
	if response.Code != http.StatusNoContent {
		t.Fatalf("rename status = %d, body = %s", response.Code, response.Body.String())
	}

	_, renamed, err := engine.findContainer(context.Background(), "rename-new")
	if err != nil {
		t.Fatalf("renamed container is not addressable by its new name: %v", err)
	}
	if renamed.ID != original.ID || renamed.Name != "rename-new" {
		t.Fatalf("renamed record = ID %q name %q, want ID %q name rename-new", renamed.ID, renamed.Name, original.ID)
	}
	if _, _, err := engine.findContainer(context.Background(), "rename-old"); statusOf(err) != http.StatusNotFound {
		t.Fatalf("old name lookup status = %d, want 404 (err %v)", statusOf(err), err)
	}

	select {
	case event := <-events:
		if event.Type != "container" || event.Action != "rename" || event.ID != original.ID ||
			event.Actor.Attributes["name"] != "rename-new" || event.Actor.Attributes["oldName"] != "rename-old" {
			t.Fatalf("unexpected rename event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("rename did not publish a container event")
	}

	conflict := httptest.NewRecorder()
	engine.ServeHTTP(conflict, httptest.NewRequest(http.MethodPost, "/containers/rename-new/rename?name=rename-occupied", nil))
	if conflict.Code != http.StatusConflict {
		t.Fatalf("rename to an occupied name status = %d, body = %s", conflict.Code, conflict.Body.String())
	}
	_, stillNamed, err := engine.findContainer(context.Background(), "rename-new")
	if err != nil || stillNamed.ID != original.ID {
		t.Fatalf("conflicted rename changed the original record: %+v, %v", stillNamed, err)
	}
}

func TestRenameContainerRejectsInvalidNamesAndNoOpsOnTheCurrentName(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.routes()
	engine.testContainer(t, "container-rename-validation", "rename-validation", nil, "")

	invalid := httptest.NewRecorder()
	engine.ServeHTTP(invalid, httptest.NewRequest(http.MethodPost, "/containers/rename-validation/rename?name=Not_A_Label", nil))
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("invalid rename status = %d, body = %s", invalid.Code, invalid.Body.String())
	}

	same := httptest.NewRecorder()
	engine.ServeHTTP(same, httptest.NewRequest(http.MethodPost, "/containers/rename-validation/rename?name=rename-validation", nil))
	if same.Code != http.StatusNoContent {
		t.Fatalf("same-name rename status = %d, body = %s", same.Code, same.Body.String())
	}
}
