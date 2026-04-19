package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"distributed-browser-execution/backend/config"
	"distributed-browser-execution/backend/coordinator"
	"distributed-browser-execution/backend/db"

	"github.com/go-chi/chi/v5"
	"github.com/gorilla/websocket"
)

type ResearcherHandler struct {
	coord    *coordinator.Coordinator
	db       *db.DB
	cfg      *config.Config
	upgrader websocket.Upgrader
}

func NewResearcherHandler(coord *coordinator.Coordinator, database *db.DB, cfg *config.Config) *ResearcherHandler {
	return &ResearcherHandler{
		coord: coord,
		db:    database,
		cfg:   cfg,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	}
}

// ---------------------------------------------------------------------------
// POST /sessions
// ---------------------------------------------------------------------------

type createSessionRequest struct {
	ChunkSize int64 `json:"chunk_size"` // optional; defaults to config value
}

type createSessionResponse struct {
	SessionID string `json:"session_id"`
	ChunkSize int64  `json:"chunk_size"`
}

// CreateSession handles POST /sessions.
func (h *ResearcherHandler) CreateSession(w http.ResponseWriter, r *http.Request) {
	var req createSessionRequest
	if r.ContentLength > 0 {
		json.NewDecoder(r.Body).Decode(&req) //nolint:errcheck — optional body
	}
	chunkSize := req.ChunkSize
	if chunkSize <= 0 {
		chunkSize = h.cfg.DefaultChunkSize
	}

	sess := h.coord.CreateSession(chunkSize)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(createSessionResponse{SessionID: sess.ID, ChunkSize: chunkSize})
}

// ---------------------------------------------------------------------------
// POST /sessions/{sessionID}/runs
// ---------------------------------------------------------------------------
type startRunRequest struct {
	DatasetURLs  []string `json:"dataset_urls"`
	PartitionSQL string   `json:"partition_sql"`
	MergeSQL     string   `json:"merge_sql"`
}

type startRunResponse struct {
	SessionID string `json:"session_id"`
	RunNumber int    `json:"run_number"`
}

// detectFormat infers "parquet" or "csv" from a URL's path component.
// Defaults to "parquet" when the extension is ambiguous.
func detectFormat(rawURL string) string {
	path := strings.ToLower(rawURL)
	if idx := strings.IndexByte(path, '?'); idx >= 0 {
		path = path[:idx]
	}
	if strings.HasSuffix(path, ".csv") || strings.HasSuffix(path, ".csv.gz") {
		return "csv"
	}
	return "parquet"
}

// StartRun handles POST /sessions/{sessionID}/runs.
func (h *ResearcherHandler) StartRun(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")

	sess, ok := h.coord.GetSession(sessionID)
	if !ok {
		http.Error(w, "session not found", http.StatusNotFound)
		return
	}

	var req startRunRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(req.DatasetURLs) == 0 || req.PartitionSQL == "" || req.MergeSQL == "" {
		http.Error(w, "dataset_urls, partition_sql, and merge_sql are required", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()

	chunkSize := sess.ChunkSize

	var specs []coordinator.ChunkSpec

	for _, url := range req.DatasetURLs {
		format := detectFormat(url)
		switch format {
		case "csv":
			rowCount, err := h.db.CSVRowCount(ctx, url)
			if err != nil {
				http.Error(w, "read dataset metadata for "+url+": "+err.Error(), http.StatusBadRequest)
				return
			}
			if rowCount == 0 {
				http.Error(w, "dataset has no rows: "+url, http.StatusBadRequest)
				return
			}
			for _, s := range chunkSpecs(rowCount, chunkSize) {
				s.SourceURL = url
				s.Format = "csv"
				specs = append(specs, s)
			}

		default: // parquet
			rowGroups, err := h.db.ParquetRowGroups(ctx, url)
			if err != nil {
				http.Error(w, "read dataset metadata for "+url+": "+err.Error(), http.StatusBadRequest)
				return
			}
			if len(rowGroups) == 0 {
				http.Error(w, "dataset has no row groups: "+url, http.StatusBadRequest)
				return
			}
			var totalRows int64
			for _, n := range rowGroups {
				totalRows += n
			}
			for _, s := range chunkSpecs(totalRows, chunkSize) {
				s.SourceURL = url
				s.Format = "parquet"
				specs = append(specs, s)
			}
		}
	}

	run, err := h.coord.CreateRun(sessionID, req.PartitionSQL, req.MergeSQL, specs)
	if err != nil {
		http.Error(w, "create run: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(startRunResponse{SessionID: sessionID, RunNumber: run.RunNumber})
}

// ---------------------------------------------------------------------------
// POST /sessions/{sessionID}/runs/{runNumber}/cancel
// ---------------------------------------------------------------------------

// CancelRun handles POST /sessions/{sessionID}/runs/{runNumber}/cancel.
func (h *ResearcherHandler) CancelRun(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")
	runNumberStr := chi.URLParam(r, "runNumber")

	runNumber, err := strconv.Atoi(runNumberStr)
	if err != nil {
		http.Error(w, "invalid run number", http.StatusBadRequest)
		return
	}

	if err := h.coord.CancelRun(sessionID, runNumber); err != nil {
		msg := err.Error()
		// Distinguish "not found" from "not cancellable" (wrong status).
		if strings.Contains(msg, "not found") {
			http.Error(w, msg, http.StatusNotFound)
			return
		}
		http.Error(w, msg, http.StatusConflict)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// ---------------------------------------------------------------------------
// GET /ws/sessions/{sessionID}
// ---------------------------------------------------------------------------

// SessionWS handles GET /ws/sessions/{sessionID} — streams all events for the
// session to the researcher. Reconnection-safe: current state is replayed on subscribe.
//
// The connection carries two kinds of messages:
//   - JSON text frames: coordinator events (partition_complete, merge_ready, etc.)
//   - Binary frames: chunk result data, framed as [36-byte chunkID][parquet bytes]
//
// A single write mutex serialises both writers to avoid data races on the conn.
func (h *ResearcherHandler) SessionWS(w http.ResponseWriter, r *http.Request) {
	sessionID := chi.URLParam(r, "sessionID")

	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	// writeMu serialises JSON and binary writes so both goroutines share the conn safely.
	var writeMu sync.Mutex

	events := make(chan coordinator.Event, 16)
	if !h.coord.Subscribe(sessionID, events) {
		writeMu.Lock()
		conn.WriteJSON(coordinator.Event{Type: "error", Error: "session not found"})
		writeMu.Unlock()
		return
	}
	defer h.coord.Unsubscribe(sessionID, events)

	researcherCh := h.coord.ResearcherCh(sessionID)
	if researcherCh == nil {
		return
	}

	done := make(chan struct{})

	// Read pump — keeps the connection alive and detects client disconnects.
	go func() {
		defer close(done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// Binary relay goroutine — forwards chunk result frames to the researcher.
	go func() {
		for {
			select {
			case <-done:
				return
			case frame, ok := <-researcherCh:
				if !ok {
					return
				}
				writeMu.Lock()
				conn.WriteMessage(websocket.BinaryMessage, frame)
				writeMu.Unlock()
			}
		}
	}()

	// JSON event loop — forwards coordinator events to the researcher.
	for {
		select {
		case <-done:
			return
		case event, ok := <-events:
			if !ok {
				return
			}
			writeMu.Lock()
			err := conn.WriteJSON(event)
			writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}
