package main

import (
	"arithqueue/internal/api"
	"arithqueue/internal/handlers"
	"arithqueue/internal/service"
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	workers := flag.Int("workers", 2, "number of workers")
	queueSize := flag.Int("queue", 1000, "queue size")
	period := flag.Int("period", 5, "period")
	flag.Parse()

	srv := service.NewService(*workers, *queueSize, *period)
	handl := handlers.NewHandlers(srv)
	apiServer := api.NewAPI(handl)

	httpServer := &http.Server{
		Addr:    *addr,
		Handler: apiServer.Handler(),
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		log.Printf("listening on %s", *addr)
		log.Printf("Number of workers: %d", *workers)
		log.Printf("Queue size: %d", *queueSize)
		log.Printf("Cleaning period: %d", *period)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-stop
	log.Println("shutdown signal received")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}

	srv.Stop()

	log.Println("server stopped")
}
