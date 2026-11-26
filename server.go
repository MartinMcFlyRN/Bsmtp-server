package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"
)

// Config holds the server settings.
type Config struct {
	Addr           string        // listen address, e.g. ":2525"
	Hostname       string        // name announced in the greeting and EHLO
	MaxMessageSize int64         // max DATA size in bytes
	MaxRecipients  int           // max RCPT TO per message
	ReadTimeout    time.Duration // per-command read timeout
	TLSConfig      *tls.Config   // if non-nil, STARTTLS is offered
	AllowedNets    []*net.IPNet  // clients allowed to connect; nil = everyone
	ShowVersion    bool          // include the bsmtp version in banner and Received header
}

// SMTPError lets a Handler choose the reply sent to the client.
type SMTPError struct {
	Code int
	Msg  string
}

func (e *SMTPError) Error() string { return fmt.Sprintf("%d %s", e.Code, e.Msg) }

// Message is a received email.
type Message struct {
	From     string
	To       []string
	Data     []byte
	Received time.Time
	RemoteIP string
	Helo     string
}

// Handler is called for every successfully received message.
// Returning an error makes the server reply 451 to the client.
type Handler func(*Message) error

// Server is an SMTP server.
type Server struct {
	cfg     Config
	handler Handler

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	wg       sync.WaitGroup
	closing  bool
}

func NewServer(cfg Config, h Handler) *Server {
	if cfg.Hostname == "" {
		cfg.Hostname = "localhost"
	}
	if cfg.MaxMessageSize <= 0 {
		cfg.MaxMessageSize = 25 << 20
	}
	if cfg.MaxRecipients <= 0 {
		cfg.MaxRecipients = 100
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 5 * time.Minute
	}
	return &Server{cfg: cfg, handler: h, conns: make(map[net.Conn]struct{})}
}

// ListenAndServe listens on cfg.Addr and serves connections.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve accepts connections on ln until Shutdown is called.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	log.Printf("bsmtp listening on %s (hostname %s)", ln.Addr(), s.cfg.Hostname)
	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closing := s.closing
			s.mu.Unlock()
			if closing {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			return err
		}
		s.track(conn, true)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.track(conn, false)
			newSession(s, conn).serve()
		}()
	}
}

func (s *Server) track(c net.Conn, add bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if add {
		s.conns[c] = struct{}{}
	} else {
		delete(s.conns, c)
	}
}

// Shutdown stops accepting connections and waits for active sessions
// to finish, or closes them when ctx expires.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	if s.listener != nil {
		s.listener.Close()
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
		<-done
		return ctx.Err()
	}
}
