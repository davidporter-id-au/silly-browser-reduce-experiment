package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"distributed-browser-execution/backend/api"
	"distributed-browser-execution/backend/config"
	"distributed-browser-execution/backend/coordinator"
	"distributed-browser-execution/backend/db"
)

func main() {

	runtime.SetBlockProfileRate(1) // 1 captures every blocking event

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))

	cfg := config.Load()

	database, err := db.New()
	if err != nil {
		log.Fatalf("init duckdb: %v", err)
	}
	defer database.Close()

	coord := coordinator.New()

	router := api.NewRouter(cfg, coord, database)

	srv := &http.Server{
		Addr:    cfg.Addr,
		Handler: router,
	}

	go func() {
		log.Printf("listening on %s", cfg.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("serve: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down...")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("shutdown: %v", err)
	}
}
