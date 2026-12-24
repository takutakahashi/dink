package engine

import (
	"io"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

// dockerWebSocketStream adapts a Docker attach WebSocket to the byte stream
// expected by the Kubernetes attach runtime. Docker sends each stream chunk as
// a binary WebSocket message and does not use the multiplexed Docker stream
// headers on this endpoint. Writes are serialized because stdout and stderr
// share one socket and gorilla permits only one concurrent writer.
type dockerWebSocketStream struct {
	connection *websocket.Conn
	readMu     sync.Mutex
	writeMu    sync.Mutex
	pending    []byte
}

func (s *dockerWebSocketStream) Read(payload []byte) (int, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	for len(s.pending) == 0 {
		_, message, err := s.connection.ReadMessage()
		if err != nil {
			return 0, err
		}
		if len(message) > 0 {
			s.pending = message
		}
	}
	read := copy(payload, s.pending)
	s.pending = s.pending[read:]
	return read, nil
}

func (s *dockerWebSocketStream) Write(payload []byte) (int, error) {
	if len(payload) == 0 {
		return 0, nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.connection.WriteMessage(websocket.BinaryMessage, payload); err != nil {
		return 0, err
	}
	return len(payload), nil
}

func (s *dockerWebSocketStream) Close() error {
	return s.connection.Close()
}

// containerAttachWebSocket implements GET /containers/{id}/attach/ws. It uses
// the same owned-Pod and attach lease as the hijacked endpoint; only the
// upgraded transport differs.
func (e *Engine) containerAttachWebSocket(w http.ResponseWriter, r *http.Request) error {
	_, c, err := e.findContainer(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	endAttach := e.beginAttach(c.ID)
	defer endAttach()
	initial, err := e.podFor(r.Context(), c)
	if err != nil {
		return err
	}
	initiallyRunning := initial != nil && e.stateFor(r.Context(), c, initial).Running
	tty := containerIsTTY(c)

	upgrader := websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}
	connection, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		// Upgrade has already written an HTTP error response.
		return nil
	}
	defer connection.Close()

	streamCtx, streamCancel := e.streamingContext(r.Context())
	defer streamCancel()
	stream := &dockerWebSocketStream{connection: connection}
	output := streamPair{stdout: stream, stderr: stream}
	input := io.Reader(stream)
	var resizeChannel <-chan TerminalSize
	if tty {
		queue := newResizeQueue()
		key := containerResizeKey(c.ID)
		e.registerResize(key, queue)
		defer e.unregisterResize(key, queue)
		resizeChannel = queue.channel()
	}
	return e.streamContainerAttach(streamCtx, r, c, initiallyRunning, input, output, tty, resizeChannel)
}

// Ensure the adapter is also usable by future transport tests that only need
// an io.ReadWriteCloser.
var _ io.ReadWriteCloser = (*dockerWebSocketStream)(nil)
