package coordinator

import (
	"sync"

	"github.com/gorilla/websocket"
)

type Worker struct {
	ID        string
	SessionID string
	conn      *websocket.Conn
	assignCh  chan ChunkAssignment
	done      chan struct{}
	once      sync.Once
}

func newWorker(id, sessionID string, conn *websocket.Conn) *Worker {
	return &Worker{
		ID:        id,
		SessionID: sessionID,
		conn:      conn,
		// Unbuffered: assignLoop cannot pull the next chunk from pendingQ until
		// WritePump has consumed this one and sent it over the wire. This means
		// at most one chunk is in flight per worker at any moment, so a
		// disconnecting worker never loses a buffered-but-unsent chunk.
		assignCh: make(chan ChunkAssignment),
		done:     make(chan struct{}),
	}
}

func (w *Worker) cleanup(unregister func(id string)) {
	w.once.Do(func() {
		close(w.done)
		w.conn.Close()
		unregister(w.ID)
	})
}

// ReadPump reads messages from the browser. It drives the worker lifecycle:
// when the connection closes, cleanup is called which triggers re-queuing of
// any in-flight chunk. Heartbeat messages are forwarded to onHeartbeat.
func (w *Worker) ReadPump(onHeartbeat func(workerID, chunkID string), unregister func(id string)) {
	defer w.cleanup(unregister)
	for {
		var msg WorkerMessage
		if err := w.conn.ReadJSON(&msg); err != nil {
			return
		}
		if msg.Type == "heartbeat" && msg.ChunkID != "" {
			onHeartbeat(w.ID, msg.ChunkID)
		}
	}
}

// WritePump sends assignments from assignCh to the browser.
// It exits when done is closed or a write fails.
func (w *Worker) WritePump(unregister func(id string)) {
	defer w.cleanup(unregister)
	for {
		select {
		case <-w.done:
			return
		case assignment := <-w.assignCh:
			if err := w.conn.WriteJSON(assignment); err != nil {
				return
			}
		}
	}
}
