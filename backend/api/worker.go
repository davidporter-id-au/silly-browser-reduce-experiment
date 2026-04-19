package api

import (
	"io"
	"net/http"

	"distributed-browser-execution/backend/coordinator"

	"github.com/go-chi/chi/v5"
	"github.com/gorilla/websocket"
)

type WorkerHandler struct {
	coord    *coordinator.Coordinator
	upgrader websocket.Upgrader
}

func NewWorkerHandler(coord *coordinator.Coordinator) *WorkerHandler {
	return &WorkerHandler{
		coord: coord,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	}
}

// WorkerWS handles GET /ws/worker?session=<sessionID>.
// On connect: coordinator registers the worker within the session and begins
// pushing chunk assignments. The worker sends heartbeat messages every 30s.
func (h *WorkerHandler) WorkerWS(w http.ResponseWriter, r *http.Request) {
	sessionID := r.URL.Query().Get("session")
	if sessionID == "" {
		http.Error(w, "session query parameter required", http.StatusBadRequest)
		return
	}

	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	worker, err := h.coord.RegisterWorker(sessionID, conn)
	if err != nil {
		conn.WriteJSON(coordinator.Event{Type: "error", Error: err.Error()})
		conn.Close()
		return
	}

	unregister := h.coord.UnregisterFunc()
	go worker.WritePump(unregister)
	worker.ReadPump(h.coord.Heartbeat, unregister)
}

// UploadChunkResult handles POST /chunks/{chunkID}/result.
// Workers POST their partial result as a Parquet file after running partition_sql.
// The server reads the bytes into memory, forwards them to the researcher's
// WebSocket as a binary frame, then discards the bytes — nothing is written to disk.
func (h *WorkerHandler) UploadChunkResult(w http.ResponseWriter, r *http.Request) {
	chunkID := chi.URLParam(r, "chunkID")

	chunk, ok := h.coord.GetChunk(chunkID)
	if !ok {
		http.Error(w, "chunk not found", http.StatusNotFound)
		return
	}
	if chunk.Status == coordinator.ChunkComplete {
		w.WriteHeader(http.StatusOK) // idempotent
		return
	}

	// If the run was cancelled, silently discard the upload.
	if run, ok := h.coord.GetRunByID(chunk.JobID); ok && run.Status == coordinator.RunCancelled {
		w.WriteHeader(http.StatusOK)
		return
	}

	data, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if err := h.coord.ForwardChunkResult(chunk.SessionID, chunkID, data); err != nil {
		http.Error(w, "forward chunk result: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if err := h.coord.CompleteChunk(chunkID); err != nil {
		http.Error(w, "complete chunk: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}
