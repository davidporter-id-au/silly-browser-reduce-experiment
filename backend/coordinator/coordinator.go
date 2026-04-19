package coordinator

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const HeartbeatTimeout = 2 * time.Minute

type Coordinator struct {
	mu       sync.RWMutex
	sessions map[string]*Session
	chunks   map[string]*Chunk
	workers  map[string]*Worker // workerID → Worker (across all sessions)
}

func New() *Coordinator {
	c := &Coordinator{
		sessions: make(map[string]*Session),
		chunks:   make(map[string]*Chunk),
		workers:  make(map[string]*Worker),
	}
	go c.sweepLoop()
	return c
}

// ---------------------------------------------------------------------------
// Session management
// ---------------------------------------------------------------------------

// CreateSession generates a new session UUID, stores it and returns it.
// chunkSize specifies rows per chunk for this session (must be > 0).
func (c *Coordinator) CreateSession(chunkSize int64) *Session {
	s := &Session{
		ID:           uuid.NewString(),
		ChunkSize:    chunkSize,
		pendingQ:     make(chan *Chunk, 10_000),
		researcherCh: make(chan []byte, 1_000),
	}
	c.mu.Lock()
	c.sessions[s.ID] = s
	c.mu.Unlock()
	slog.Info("session created", "session_id", s.ID, "chunk_size", chunkSize)
	return s
}

// GetSession returns the session with the given ID.
func (c *Coordinator) GetSession(id string) (*Session, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s, ok := c.sessions[id]
	return s, ok
}

// ---------------------------------------------------------------------------
// Run management
// ---------------------------------------------------------------------------

// CreateRun registers a new run within a session and enqueues one chunk per ChunkSpec.
func (c *Coordinator) CreateRun(sessionID, partitionSQL, mergeSQL string, specs []ChunkSpec) (*Run, error) {
	c.mu.Lock()
	sess, ok := c.sessions[sessionID]
	if !ok {
		c.mu.Unlock()
		return nil, fmt.Errorf("session %s not found", sessionID)
	}

	sess.mu.Lock()
	runNumber := len(sess.runs) + 1
	runID := uuid.NewString()
	run := &Run{
		ID:           runID,
		RunNumber:    runNumber,
		SessionID:    sessionID,
		Status:       RunRunning,
		PartitionSQL: partitionSQL,
		MergeSQL:     mergeSQL,
		CreatedAt:    time.Now(),
	}
	for _, spec := range specs {
		chunk := &Chunk{
			ID:        uuid.NewString(),
			JobID:     runID,
			SessionID: sessionID,
			SourceURL: spec.SourceURL,
			Format:    spec.Format,
			Offset:    spec.Offset,
			Limit:     spec.Limit,
			Status:    ChunkPending,
		}
		run.Chunks = append(run.Chunks, chunk)
		c.chunks[chunk.ID] = chunk
	}
	sess.runs = append(sess.runs, run)
	sess.mu.Unlock()
	c.mu.Unlock()

	slog.Info("run created",
		"session_id", sessionID,
		"run_number", runNumber,
		"chunk_count", len(run.Chunks),
	)

	// Enqueue chunks into the session's shared queue so idle workers pick them up.
	for _, chunk := range run.Chunks {
		sess.pendingQ <- chunk
	}
	return run, nil
}

// GetRun returns the run with the given runNumber within a session.
func (c *Coordinator) GetRun(sessionID string, runNumber int) (*Run, bool) {
	c.mu.RLock()
	sess, ok := c.sessions[sessionID]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for _, r := range sess.runs {
		if r.RunNumber == runNumber {
			return r, true
		}
	}
	return nil, false
}

// GetRunByID returns the run with the given run UUID (JobID field on chunks).
func (c *Coordinator) GetRunByID(runID string) (*Run, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, sess := range c.sessions {
		sess.mu.Lock()
		for _, r := range sess.runs {
			if r.ID == runID {
				sess.mu.Unlock()
				return r, true
			}
		}
		sess.mu.Unlock()
	}
	return nil, false
}

// GetChunk returns the chunk with the given ID.
func (c *Coordinator) GetChunk(id string) (*Chunk, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ch, ok := c.chunks[id]
	return ch, ok
}

// ---------------------------------------------------------------------------
// Worker management
// ---------------------------------------------------------------------------

// WorkerCount returns the number of workers currently registered for a session.
func (c *Coordinator) WorkerCount(sessionID string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	count := 0
	for _, w := range c.workers {
		if w.SessionID == sessionID {
			count++
		}
	}
	return count
}

// RegisterWorker adds a worker to a session and starts its assignment loop.
func (c *Coordinator) RegisterWorker(sessionID string, conn *websocket.Conn) (*Worker, error) {
	c.mu.RLock()
	sess, ok := c.sessions[sessionID]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("session %s not found", sessionID)
	}

	w := newWorker(uuid.NewString(), sessionID, conn)

	c.mu.Lock()
	c.workers[w.ID] = w
	c.mu.Unlock()

	count := c.WorkerCount(sessionID)
	slog.Info("worker connected", "session_id", sessionID, "worker_id", w.ID, "worker_count", count)
	c.broadcastSession(sessionID, Event{Type: "workers_updated", WorkerCount: count})

	go c.assignLoop(w, sess)
	return w, nil
}

// unregisterWorker removes a worker, drains its buffered assignCh, and
// re-queues all in-flight chunks back into the session queue.
func (c *Coordinator) unregisterWorker(workerID string) {
	c.mu.Lock()
	w, ok := c.workers[workerID]
	if !ok {
		c.mu.Unlock()
		return
	}
	sessionID := w.SessionID
	delete(c.workers, workerID)

	// Find all chunks assigned to this worker and reset them.
	type requeueItem struct {
		chunk *Chunk
		sess  *Session
	}
	var toRequeue []requeueItem
	for _, chunk := range c.chunks {
		if chunk.AssignedTo == workerID && chunk.Status == ChunkAssigned {
			chunk.Status = ChunkPending
			chunk.AssignedTo = ""
			if sess, ok2 := c.sessions[chunk.SessionID]; ok2 {
				toRequeue = append(toRequeue, requeueItem{chunk: chunk, sess: sess})
			}
		}
	}

	// Drain the worker's buffered assignCh: these assignments were sent to the
	// channel but not yet written to the WebSocket, so they were never seen by
	// the browser. Reset and re-queue them too.
	draining := true
	for draining {
		select {
		case buffered := <-w.assignCh:
			if chunk, ok2 := c.chunks[buffered.ChunkID]; ok2 && chunk.AssignedTo == workerID {
				chunk.Status = ChunkPending
				chunk.AssignedTo = ""
				if sess, ok3 := c.sessions[chunk.SessionID]; ok3 {
					toRequeue = append(toRequeue, requeueItem{chunk: chunk, sess: sess})
				}
			}
		default:
			draining = false
		}
	}
	c.mu.Unlock()

	count := c.WorkerCount(sessionID)
	slog.Info("worker disconnected", "session_id", sessionID, "worker_id", workerID, "worker_count", count)
	c.broadcastSession(sessionID, Event{Type: "workers_updated", WorkerCount: count})

	for _, item := range toRequeue {
		item.sess.pendingQ <- item.chunk
	}
}

// UnregisterFunc returns a closure suitable for passing to Worker pumps.
func (c *Coordinator) UnregisterFunc() func(string) {
	return c.unregisterWorker
}

// Heartbeat updates the last-seen time for a worker's active chunk.
func (c *Coordinator) Heartbeat(workerID, chunkID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if chunk, ok := c.chunks[chunkID]; ok && chunk.AssignedTo == workerID {
		chunk.AssignedAt = time.Now() // reuse AssignedAt as last-heartbeat
		slog.Debug("heartbeat received", "session_id", chunk.SessionID, "worker_id", workerID, "chunk_id", chunkID)
	}
}

// ---------------------------------------------------------------------------
// Chunk result forwarding
// ---------------------------------------------------------------------------

// ResearcherCh returns the binary-frame channel for the given session,
// used by the researcher WebSocket to relay chunk results. Returns nil if
// the session doesn't exist.
func (c *Coordinator) ResearcherCh(sessionID string) <-chan []byte {
	c.mu.RLock()
	sess, ok := c.sessions[sessionID]
	c.mu.RUnlock()
	if !ok {
		return nil
	}
	return sess.researcherCh
}

// ForwardChunkResult prepends the 36-byte chunk ID header to data and sends it
// to the researcher's binary channel for the given session.
func (c *Coordinator) ForwardChunkResult(sessionID string, chunkID string, data []byte) error {
	c.mu.RLock()
	sess, ok := c.sessions[sessionID]
	c.mu.RUnlock()
	if !ok {
		return fmt.Errorf("session %s not found", sessionID)
	}

	// Build framed message: 36-byte chunk ID (ASCII, zero-padded) + parquet bytes.
	frame := make([]byte, 36+len(data))
	// UUIDs are always exactly 36 ASCII characters; copy directly.
	copy(frame[:36], []byte(chunkID))
	copy(frame[36:], data)

	// Block until the researcher WebSocket goroutine drains the frame.
	// This back-pressures the upload handler rather than silently dropping results.
	sess.researcherCh <- frame
	return nil
}

// ---------------------------------------------------------------------------
// Chunk completion
// ---------------------------------------------------------------------------

// CancelRun marks a run as cancelled, stops new chunk assignments, and notifies
// both the session's researcher subscriber and all workers in the session.
func (c *Coordinator) CancelRun(sessionID string, runNumber int) error {
	c.mu.Lock()
	sess, ok := c.sessions[sessionID]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("session %s not found", sessionID)
	}
	sess.mu.Lock()
	var run *Run
	for _, r := range sess.runs {
		if r.RunNumber == runNumber {
			run = r
			break
		}
	}
	if run == nil {
		sess.mu.Unlock()
		c.mu.Unlock()
		return fmt.Errorf("run %d not found in session %s", runNumber, sessionID)
	}
	if run.Status != RunRunning {
		sess.mu.Unlock()
		c.mu.Unlock()
		return fmt.Errorf("run %d is not running (status: %s)", runNumber, run.Status)
	}
	run.Status = RunCancelled
	sess.mu.Unlock()
	c.mu.Unlock()

	slog.Info("run cancelled", "session_id", sessionID, "run_number", runNumber)

	c.broadcastSession(sessionID, Event{Type: "run_cancelled", RunNumber: runNumber})
	c.broadcastToWorkers(sessionID, WorkerMessage{Type: "run_cancelled", RunNumber: runNumber})
	return nil
}

// broadcastToWorkers sends a JSON message to all workers in the given session.
func (c *Coordinator) broadcastToWorkers(sessionID string, msg interface{}) {
	c.mu.RLock()
	var targets []*Worker
	for _, w := range c.workers {
		if w.SessionID == sessionID {
			targets = append(targets, w)
		}
	}
	c.mu.RUnlock()

	for _, w := range targets {
		select {
		case <-w.done:
			// worker already gone
		default:
			w.conn.WriteJSON(msg) //nolint:errcheck
		}
	}
}

// CompleteChunk marks a chunk done and broadcasts merge_ready when all chunks
// for the run are complete. The server no longer runs the merge; the researcher
// browser does it client-side.
func (c *Coordinator) CompleteChunk(chunkID string) error {
	c.mu.Lock()

	chunk, ok := c.chunks[chunkID]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("chunk %s not found", chunkID)
	}
	if chunk.Status == ChunkComplete {
		c.mu.Unlock()
		return nil // idempotent
	}
	chunk.Status = ChunkComplete

	sessionID := chunk.SessionID
	runID := chunk.JobID

	sess, ok := c.sessions[sessionID]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("session %s not found", sessionID)
	}

	sess.mu.Lock()
	var run *Run
	for _, r := range sess.runs {
		if r.ID == runID {
			run = r
			break
		}
	}
	sess.mu.Unlock()

	if run == nil {
		c.mu.Unlock()
		return fmt.Errorf("run %s not found in session %s", runID, sessionID)
	}

	if run.Status == RunCancelled {
		c.mu.Unlock()
		return nil // idempotent — silently discard uploads for cancelled runs
	}

	completed, total := 0, len(run.Chunks)
	for _, ch := range run.Chunks {
		if ch.Status == ChunkComplete {
			completed++
		}
	}
	allDone := completed == total

	if allDone {
		run.Status = RunComplete
	}

	runNumber := run.RunNumber

	c.mu.Unlock()

	c.broadcastProgress(sessionID, runNumber, completed, total)

	if allDone {
		slog.Info("all chunks complete, sending merge_ready",
			"session_id", sessionID,
			"run_number", runNumber,
			"total", total,
		)
		c.broadcastSession(sessionID, Event{
			Type:      "merge_ready",
			RunNumber: runNumber,
			Total:     total,
		})
	}
	return nil
}

// ---------------------------------------------------------------------------
// Pub/sub for researcher WebSocket
// ---------------------------------------------------------------------------

// Subscribe registers a channel to receive events for a session. The current
// state of all runs is sent immediately so subscribers never miss events that
// occurred before they connected.
func (c *Coordinator) Subscribe(sessionID string, ch chan<- Event) bool {
	c.mu.RLock()
	sess, ok := c.sessions[sessionID]
	c.mu.RUnlock()
	if !ok {
		return false
	}

	sess.mu.Lock()
	sess.subs = append(sess.subs, ch)
	// Snapshot current state of all runs.
	type snapshot struct {
		run       *Run
		completed int
		total     int
	}
	var snaps []snapshot
	for _, r := range sess.runs {
		completed := 0
		for _, ch := range r.Chunks {
			if ch.Status == ChunkComplete {
				completed++
			}
		}
		snaps = append(snaps, snapshot{run: r, completed: completed, total: len(r.Chunks)})
	}
	sess.mu.Unlock()

	// Send snapshots outside the lock.
	for _, s := range snaps {
		switch s.run.Status {
		case RunComplete:
			ch <- Event{
				Type:      "merge_ready",
				RunNumber: s.run.RunNumber,
				Total:     s.total,
			}
		case RunFailed:
			ch <- Event{Type: "run_failed", RunNumber: s.run.RunNumber, Error: s.run.Error}
		default:
			ch <- Event{
				Type:      "partition_complete",
				RunNumber: s.run.RunNumber,
				Completed: s.completed,
				Total:     s.total,
			}
		}
	}
	return true
}

// Unsubscribe removes a channel from a session's subscriber list and closes it.
func (c *Coordinator) Unsubscribe(sessionID string, ch chan<- Event) {
	c.mu.RLock()
	sess, ok := c.sessions[sessionID]
	c.mu.RUnlock()
	if !ok {
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for i, s := range sess.subs {
		if s == ch {
			sess.subs = append(sess.subs[:i], sess.subs[i+1:]...)
			close(ch)
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// assignLoop runs per worker. It pulls chunks from the session's pending queue
// and sends them to the worker.
func (c *Coordinator) assignLoop(w *Worker, sess *Session) {
	for {
		select {
		case <-w.done:
			return
		case chunk := <-sess.pendingQ:
			c.mu.Lock()

			sess.mu.Lock()
			var run *Run
			for _, r := range sess.runs {
				if r.ID == chunk.JobID {
					run = r
					break
				}
			}
			sess.mu.Unlock()

			valid := run != nil && run.Status == RunRunning && chunk.Status == ChunkPending
			if valid {
				chunk.Status = ChunkAssigned
				chunk.AssignedTo = w.ID
				chunk.AssignedAt = time.Now()
			}
			c.mu.Unlock()

			if !valid {
				continue // stale chunk, discard
			}

			slog.Info("chunk assigned",
				"session_id", sess.ID,
				"run_number", run.RunNumber,
				"chunk_id", chunk.ID,
				"worker_id", w.ID,
			)

			assignment := ChunkAssignment{
				Type:         "assign",
				ChunkID:      chunk.ID,
				JobID:        chunk.JobID,
				SessionID:    sess.ID,
				RunNumber:    run.RunNumber,
				PartitionSQL: run.PartitionSQL,
				SourceURL:    chunk.SourceURL,
				Format:       chunk.Format,
				Offset:       chunk.Offset,
				Limit:        chunk.Limit,
				UploadPath:   fmt.Sprintf("/chunks/%s/result", chunk.ID),
			}

			select {
			case w.assignCh <- assignment:
			case <-w.done:
				// Worker disconnected before we could send; re-queue the chunk.
				c.mu.Lock()
				if chunk.Status == ChunkAssigned && chunk.AssignedTo == w.ID {
					chunk.Status = ChunkPending
					chunk.AssignedTo = ""
				}
				c.mu.Unlock()
				sess.pendingQ <- chunk
				return
			}
		}
	}
}

func (c *Coordinator) broadcastProgress(sessionID string, runNumber, completed, total int) {
	c.broadcastSession(sessionID, Event{
		Type:      "partition_complete",
		RunNumber: runNumber,
		Completed: completed,
		Total:     total,
	})
}

func (c *Coordinator) broadcastSession(sessionID string, event Event) {
	c.mu.RLock()
	sess, ok := c.sessions[sessionID]
	c.mu.RUnlock()
	if !ok {
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for _, ch := range sess.subs {
		select {
		case ch <- event:
		default: // drop if subscriber is slow; they'll get state on reconnect
		}
	}
}

// sweepLoop periodically re-queues chunks whose workers have gone silent.
func (c *Coordinator) sweepLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		c.reapTimedOut()
	}
}

func (c *Coordinator) reapTimedOut() {
	type requeue struct {
		chunk *Chunk
		sess  *Session
	}
	var toRequeue []requeue

	c.mu.Lock()
	now := time.Now()
	for _, chunk := range c.chunks {
		if chunk.Status == ChunkAssigned && now.Sub(chunk.AssignedAt) > HeartbeatTimeout {
			slog.Warn("chunk timed out and re-queued",
				"session_id", chunk.SessionID,
				"chunk_id", chunk.ID,
				"assigned_to", chunk.AssignedTo,
			)
			chunk.Status = ChunkPending
			chunk.AssignedTo = ""
			if sess, ok := c.sessions[chunk.SessionID]; ok {
				toRequeue = append(toRequeue, requeue{chunk: chunk, sess: sess})
			}
		}
	}
	c.mu.Unlock()

	for _, item := range toRequeue {
		slog.Debug("chunk re-queued by sweep", "session_id", item.chunk.SessionID, "chunk_id", item.chunk.ID)
		item.sess.pendingQ <- item.chunk
	}
}
