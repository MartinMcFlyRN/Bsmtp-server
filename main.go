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
	if len(os.Args) > 1 && os.Args[1] == "queue" {
		os.Exit(queueCommand(os.Args[2:], os.Stdout, os.Stderr))
	}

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
	deliverer := cfg.deliverer()
	queue, err := NewQueue(cfg.queueConfig(), deliverer.Deliver)
	if err != nil {
		log.Fatalf("opening queue %s: %v", cfg.Queue.Dir, err)
	}
	defer queue.Close()
	log.Printf("queue: %s, max retries %d", cfg.rateSummary(), cfg.Queue.MaxRetries)

	srv := NewServer(srvCfg, func(m *Message) error {
		return queue.Enqueue(m.From, m.To, m.Data)
	})

	qctx, stopQueue := context.WithCancel(context.Background())
	queueDone := make(chan struct{})
	go func() { queue.Run(qctx); close(queueDone) }()
	go func() {
		if err := queue.ServeControl(qctx); err != nil {
			log.Printf("control socket disabled (bsmtp queue commands need the server stopped): %v", err)
		}
	}()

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
			deliverer.Close() // QUIT open connections
		case <-time.After(30 * time.Second):
			log.Println("queue: in-flight deliveries still running, exiting anyway (they will be retried)")
		}
	}
}
