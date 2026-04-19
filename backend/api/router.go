package api

import (
	"net/http"

	"distributed-browser-execution/backend/config"
	"distributed-browser-execution/backend/coordinator"
	"distributed-browser-execution/backend/db"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

func NewRouter(cfg *config.Config, coord *coordinator.Coordinator, database *db.DB) http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(cors)

	researcher := NewResearcherHandler(coord, database, cfg)
	worker := NewWorkerHandler(coord)

	// Researcher endpoints
	r.Post("/sessions", researcher.CreateSession)
	r.Post("/sessions/{sessionID}/runs", researcher.StartRun)
	r.Post("/sessions/{sessionID}/runs/{runNumber}/cancel", researcher.CancelRun)
	r.Get("/ws/sessions/{sessionID}", researcher.SessionWS)

	// Worker endpoints
	r.Get("/ws/worker", worker.WorkerWS)
	r.Post("/chunks/{chunkID}/result", worker.UploadChunkResult)

	return r
}
