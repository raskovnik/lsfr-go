package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"lsfrt/internal/api"
	"lsfrt/internal/api/handlers"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	port := flag.Int("port", 3000, "Port to run the server on")
	WorkingDir := flag.String("working-dir", "./", "Server's working directory")
	flag.Parse()

	addr := fmt.Sprintf(":%d", *port)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wal, err := handlers.OpenWAL(filepath.Join(*WorkingDir, "wal.jsonl"))

	if wal == nil {
		fmt.Println("wal from main.go is nil")
		return
	}

	if err != nil {
		log.Fatal(err)
	}

	KVStore := &handlers.KV{
		KVStore: make(map[string]string),
		Path:    *WorkingDir,
		WAL:     wal,
	}

	// start server
	router := api.SetupRoutes(KVStore)

	// take periodic snapshots
	go func() {
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if err := KVStore.TakeSnapshot(); err != nil {
					log.Println("snapshot error:", err)
				}
			case <-ctx.Done():
				log.Println("snapshot loop stopped")
				return
			}
		}
	}()

	server := &http.Server{
		Addr:    addr,
		Handler: router,
	}

	go func() {
		log.Println("Server running on port", *port)
		log.Println("Server's working directory", *WorkingDir)
		server.ListenAndServe()
	}()

	// graceful shutdown
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)

	<-sig
	log.Println("shutting down...")

	// stop accepting new requests
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shutdownCancel()

	server.Shutdown(shutdownCtx)

	log.Println("saving data to disk")
	KVStore.SaveToDisk()

	log.Println("Done...")

}
