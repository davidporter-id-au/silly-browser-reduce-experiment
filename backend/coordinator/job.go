package coordinator

import (
	"sync"
	"time"
)

type RunStatus string

const (
	RunRunning   RunStatus = "running"
	RunMerging   RunStatus = "merging"
	RunComplete  RunStatus = "complete"
	RunFailed    RunStatus = "failed"
	RunCancelled RunStatus = "cancelled"
)

// Keep old aliases so that any remaining references compile.
const (
	JobRunning  = RunRunning
	JobMerging  = RunMerging
	JobComplete = RunComplete
	JobFailed   = RunFailed
)

type ChunkStatus string

const (
	ChunkPending  ChunkStatus = "pending"
	ChunkAssigned ChunkStatus = "assigned"
	ChunkComplete ChunkStatus = "complete"
)

// Run is a single execution within a Session.
type Run struct {
	ID           string
	RunNumber    int // 1-based counter within the session
	SessionID    string
	Status       RunStatus
	PartitionSQL string
	MergeSQL     string
	Error        string
	Chunks       []*Chunk
	CreatedAt    time.Time
}

// Job is an alias for Run for backwards compatibility within the package.
type Job = Run

// Session holds workers and runs for a single researcher session.
type Session struct {
	ID        string
	ChunkSize int64 // rows per chunk for this session
	mu        sync.Mutex
	runs      []*Run
	subs      []chan<- Event

	// pendingQ is the work queue shared by all workers in this session.
	pendingQ chan *Chunk

	// researcherCh carries binary chunk-result frames to the researcher WebSocket.
	researcherCh chan []byte
}

// ChunkSpec describes one unit of work passed to CreateRun.
type ChunkSpec struct {
	SourceURL string
	Format    string // "parquet" | "csv"
	Offset    int64  // row offset within the source file
	Limit     int64  // number of rows to process
}

type Chunk struct {
	ID         string
	JobID      string // RunID
	SessionID  string
	SourceURL  string // researcher-provided URL; workers download directly
	Format     string // "parquet" | "csv"
	Offset     int64  // row offset within the source file
	Limit      int64  // number of rows to process
	Status     ChunkStatus
	AssignedTo string
	AssignedAt time.Time
}

// Event is broadcast to researcher WebSocket subscribers.
// Types: "partition_complete", "merge_ready", "run_failed", "error", "workers_updated"
type Event struct {
	Type        string `json:"type"`
	RunNumber   int    `json:"run_number,omitempty"`
	Completed   int    `json:"completed,omitempty"`
	Total       int    `json:"total,omitempty"`
	Error       string `json:"error,omitempty"`
	WorkerCount int    `json:"worker_count,omitempty"`
}

// ChunkAssignment is sent to a volunteer worker over WebSocket.
type ChunkAssignment struct {
	Type         string `json:"type"`
	ChunkID      string `json:"chunk_id"`
	JobID        string `json:"job_id"` // RunID (kept as job_id for wire compat)
	SessionID    string `json:"session_id"`
	RunNumber    int    `json:"run_number"`
	PartitionSQL string `json:"partition_sql"`
	SourceURL    string `json:"source_url"`  // fetch the data directly from here
	Format       string `json:"format"`      // "parquet" | "csv"
	Offset       int64  `json:"offset"`      // row offset within the source file
	Limit        int64  `json:"limit"`       // number of rows to process
	UploadPath   string `json:"upload_path"` // POST result here (relative to coordinator)
}

// WorkerMessage is sent to or received from a worker over WebSocket.
type WorkerMessage struct {
	Type      string `json:"type"`
	ChunkID   string `json:"chunk_id,omitempty"`
	RunNumber int    `json:"run_number,omitempty"`
}
