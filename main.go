package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const defaultConfigPath = "bsmtp.toml"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "queue":
			os.Exit(queueCommand(os.Args[2:], os.Stdout, os.Stderr))
		case "dkim":
			os.Exit(dkimCommand(os.Args[2:], os.Stdout, os.Stderr))
		}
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

	signer := &dkimSigner{require: cfg.DKIM.Require}
	if cfg.DKIM.Dir != "" {
		if err := signer.reload(cfg.DKIM.Dir); err != nil {
			log.Fatalf("dkim: %v", err)
		}
		logDKIM(signer.keys.Load(), cfg.DKIM.Require)
	} else {
		log.Printf("dkim: signing disabled")
	}

	srv := NewServer(srvCfg, func(m *Message) error {
		if err := signer.sign(m); err != nil {
			return err
		}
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
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)

wait:
	for {
		select {
		case err := <-errc:
			log.Fatal(err)
		case <-hup:
			if cfg.DKIM.Dir == "" {
				continue
			}
			if err := signer.reload(cfg.DKIM.Dir); err != nil {
				log.Printf("dkim: reload failed, keeping the previous keys: %v", err)
				continue
			}
			logDKIM(signer.keys.Load(), cfg.DKIM.Require)
		case <-sig:
			break wait
		}
	}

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

func logDKIM(ks *DKIMKeys, require bool) {
	if ks.Len() == 0 {
		log.Printf("dkim: no keys in %s, messages are sent unsigned", ks.Dir)
		return
	}
	policy := "unsigned if no key matches"
	if require {
		policy = "rejected if no key matches"
	}
	log.Printf("dkim: signing for %d domains from %s (%s): %s", ks.Len(), ks.Dir, policy, strings.Join(ks.Domains(), ", "))
}
