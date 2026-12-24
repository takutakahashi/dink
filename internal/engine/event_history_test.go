package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func eventsRequest(t *testing.T, engine *Engine, query url.Values) []Event {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/events?"+query.Encode(), nil)
	response := httptest.NewRecorder()
	if err := engine.eventsHandler(response, request); err != nil {
		t.Fatalf("events handler: %v", err)
	}
	var events []Event
	decoder := json.NewDecoder(response.Body)
	for decoder.More() {
		var event Event
		if err := decoder.Decode(&event); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		events = append(events, event)
	}
	return events
}

func TestEventsReplaysBufferedRange(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)

	engine.emitContainer("create", ContainerRecord{ID: "c1", Name: "web", Config: ContainerConfig{Image: "busybox:1.37"}}, nil)
	boundary := time.Now()
	time.Sleep(time.Millisecond)
	engine.emitContainer("exec_create: true", ContainerRecord{ID: "c1", Name: "web", Config: ContainerConfig{Image: "busybox:1.37"}}, map[string]string{"execID": "exec-1"})
	until := time.Now()
	time.Sleep(time.Millisecond)

	all := eventsRequest(t, engine, url.Values{"until": {until.Format(time.RFC3339Nano)}})
	if len(all) != 2 || all[0].Action != "create" || all[1].Action != "exec_create: true" {
		t.Fatalf("until replay = %#v, want create then exec_create", all)
	}

	since := url.Values{
		"since":   {boundary.Format(time.RFC3339Nano)},
		"until":   {until.Format(time.RFC3339Nano)},
		"filters": {`{"event":{"exec_create":true}}`},
	}
	replayed := eventsRequest(t, engine, since)
	if len(replayed) != 1 || replayed[0].Action != "exec_create: true" {
		t.Fatalf("since+filter replay = %#v, want only exec_create", replayed)
	}
	if replayed[0].Actor.Attributes["execID"] != "exec-1" {
		t.Fatalf("replayed execID = %q, want exec-1", replayed[0].Actor.Attributes["execID"])
	}
}

func TestEventsRejectsSinceAfterUntil(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	err := engine.eventsHandler(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/events?since=2000&until=1000", nil))
	if err == nil || statusOf(err) != http.StatusBadRequest {
		t.Fatalf("since after until error = %v, want 400", err)
	}
}

func TestEventHistoryHandoffDoesNotDuplicate(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	engine.emitContainer("create", ContainerRecord{ID: "c1", Name: "web"}, nil)

	history, subscriber := engine.subscribeEventsWithHistory()
	defer engine.unsubscribeEvents(subscriber)
	if len(history) != 1 || history[0].Action != "create" {
		t.Fatalf("history = %#v, want the create event", history)
	}

	engine.emitContainer("start", ContainerRecord{ID: "c1", Name: "web"}, nil)
	select {
	case event := <-subscriber:
		if event.Action != "start" {
			t.Fatalf("live event = %#v, want start", event)
		}
	case <-time.After(time.Second):
		t.Fatal("live event was not delivered after subscribing")
	}
	select {
	case event := <-subscriber:
		t.Fatalf("unexpected extra live event %#v", event)
	default:
	}
}

func TestEventHistoryIsBounded(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	for i := 0; i < eventHistoryLimit+16; i++ {
		engine.emit("volume", "create", "vol", map[string]string{"name": string(rune(i))})
	}
	history, subscriber := engine.subscribeEventsWithHistory()
	defer engine.unsubscribeEvents(subscriber)
	if len(history) != eventHistoryLimit {
		t.Fatalf("history length = %d, want %d", len(history), eventHistoryLimit)
	}
	first := history[0].Actor.Attributes["name"]
	if first != string(rune(16)) {
		t.Fatalf("oldest retained = %q, want the 17th emitted event", first)
	}
	if got, want := history[len(history)-1].Actor.Attributes["name"], string(rune(eventHistoryLimit+15)); got != want {
		t.Fatalf("newest retained = %q, want the last emitted event", got)
	}
}
