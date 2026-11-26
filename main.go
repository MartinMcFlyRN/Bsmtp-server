package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const defaultConfigPath = "bsmtp.toml"

func main() {
	configPath := flag.String("config", defaultConfigPath, "path to the configuration file")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("bsmtp", version)
		return
	}

	explicit := false
	flag.Visit(func(f *flag.Flag) { explicit = explicit || f.Name == "config" })

	cfg, err := loadConfig(*configPath, explicit)
	switch {
	case errors.Is(err, os.ErrNotExist) && !explicit:
		log.Printf("config %s not found, using defaults", *configPath)
	case err != nil:
		log.Fatalf("config %s: %v", *configPath, err)
	default:
		log.Printf("config loaded from %s", *configPath)
	}

	log.Printf("bsmtp %s starting", version)

	srvCfg, err := cfg.serverConfig()
	if err != nil {
		log.Fatal(err)
	}
	queue, err := NewQueue(cfg.queueConfig(), cfg.deliverer().Deliver)
	if err != nil {
		log.Fatalf("opening queue: %v", err)
	}
	defer queue.Close()
	log.Printf("queue: %s, max retries %d", cfg.rateSummary(), cfg.Queue.MaxRetries)

	srv := NewServer(srvCfg, func(m *Message) error {
		return queue.Enqueue(m.From, m.To, m.Data)
	})

	qctx, stopQueue := context.WithCancel(context.Background())
	queueDone := make(chan struct{})
	go func() { queue.Run(qctx); close(queueDone) }()

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errc:
		log.Fatal(err)
	case <-sig:
		log.Println("shutting down...")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
		stopQueue()
		select {
		case <-queueDone:
		case <-time.After(30 * time.Second):
			log.Println("queue: in-flight deliveries still running, exiting anyway (they will be retried)")
		}
	}
}
