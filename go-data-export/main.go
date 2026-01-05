package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gajurelkshitiz/go-data-export/db"
	"github.com/gajurelkshitiz/go-data-export/handler"
)

func main() {
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    // Initialize DB connection
    if err := db.Init(ctx); err != nil {
        log.Fatalf("Failed to init DB: %v", err)
    }
    defer db.Close(ctx)

    mux := http.NewServeMux()
    mux.HandleFunc("/export", handler.ExportCSVHandler)

    srv := &http.Server{
        Addr:    ":8080",
        Handler: mux,
    }

    // Graceful shutdown
    go func() {
        stop := make(chan os.Signal, 1)
        signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
        <-stop

        log.Println("Shutting down server...")
        shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
        defer shutdownCancel()
        if err := srv.Shutdown(shutdownCtx); err != nil {
            log.Fatalf("Server Shutdown Failed: %v", err)
        }
    }()

    log.Println("HTTP server listening on :8080")
    if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
        log.Fatalf("HTTP server failed: %v", err)
    }
}
