package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/example/distributed-task-orchestration-platform/orchestrator/internal/api"
	"github.com/example/distributed-task-orchestration-platform/orchestrator/internal/dag"
	"github.com/example/distributed-task-orchestration-platform/orchestrator/internal/events"
	"github.com/example/distributed-task-orchestration-platform/orchestrator/internal/scheduler"
)

func main() {
	logger := log.New(os.Stdout, "orchestrator ", log.LstdFlags|log.LUTC)

	eventStore := events.NewInMemoryStore()
	engine := dag.NewEngine(eventStore)
	sched := scheduler.NewLocalScheduler(engine, eventStore, logger)

	mux := http.NewServeMux()
	mux.Handle("/healthz", api.HealthHandler())
	mux.Handle("/workflows", api.WorkflowHandler(sched))
	mux.Handle("/events", api.EventHandler(eventStore))

	server := &http.Server{
		Addr:              ":8080",
		Handler:           api.LoggingMiddleware(logger, mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Printf("HTTP API listening on %s", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		logger.Printf("shutdown error: %v", err)
	}

	payload, _ := json.MarshalIndent(eventStore.Events(), "", "  ")
	logger.Printf("exiting with %d events captured", len(eventStore.Events()))
	logger.Printf("events snapshot: %s", string(payload))
}
