package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/smtp"
	"strings"
	"sync"
	"testing"
	"time"
)

func startTestServer(t *testing.T, cfg Config) (string, *[]*Message) {
	t.Helper()
	var mu sync.Mutex
	var msgs []*Message
	srv := NewServer(cfg, func(m *Message) error {
		mu.Lock()
		defer mu.Unlock()
		msgs = append(msgs, m)
		return nil
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	})
	return ln.Addr().String(), &msgs
}

func TestSendMail(t *testing.T) {
	addr, msgs := startTestServer(t, Config{Hostname: "test.local"})

	body := "Subject: Ciao\r\n\r\nPrima riga\r\n.riga con punto\r\n"
	err := smtp.SendMail(addr, nil, "alice@example.com", []string{"bob@example.com", "carol@example.com"}, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if len(*msgs) != 1 {
		t.Fatalf("got %d messages, want 1", len(*msgs))
	}
	m := (*msgs)[0]
	if m.From != "alice@example.com" || len(m.To) != 2 {
		t.Errorf("bad envelope: %+v", m)
	}
	data := string(m.Data)
	if !strings.HasPrefix(data, "Received: from") {
		t.Errorf("missing Received header: %q", data)
	}
	if !strings.HasSuffix(data, body) {
		t.Errorf("body mismatch (dot-stuffing?): %q", data)
	}
}

func dial(t *testing.T, addr string) (*bufio.Reader, net.Conn) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	r := bufio.NewReader(c)
	expect(t, r, "220")
	return r, c
}

func expect(t *testing.T, r *bufio.Reader, code string) {
	t.Helper()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("waiting for %s: %v", code, err)
		}
		if !strings.HasPrefix(line, code) {
			t.Fatalf("got %q, want %s", line, code)
		}
		if len(line) > 3 && line[3] == ' ' {
			return
		}
	}
}

func TestCommandSequence(t *testing.T) {
	addr, _ := startTestServer(t, Config{})
	r, c := dial(t, addr)

	steps := []struct{ cmd, code string }{
		{"MAIL FROM:<a@b.c>", "503"}, // before HELO
		{"EHLO client", "250"},
		{"RCPT TO:<x@y.z>", "503"}, // before MAIL
		{"DATA", "503"},
		{"MAIL FROM:<>", "250"}, // null sender
		{"MAIL FROM:<a@b.c>", "503"},
		{"RCPT TO:<invalid>", "553"},
		{"RCPT TO:<x@y.z>", "250"},
		{"RSET", "250"},
		{"RCPT TO:<x@y.z>", "503"},
		{"FOO", "500"},
		{"QUIT", "221"},
	}
	for _, s := range steps {
		fmt.Fprintf(c, "%s\r\n", s.cmd)
		expect(t, r, s.code)
	}
}

func TestMessageTooBig(t *testing.T) {
	addr, msgs := startTestServer(t, Config{MaxMessageSize: 100})
	r, c := dial(t, addr)

	fmt.Fprintf(c, "EHLO x\r\n")
	expect(t, r, "250")
	fmt.Fprintf(c, "MAIL FROM:<a@b.c> SIZE=1000\r\n")
	expect(t, r, "552")
	fmt.Fprintf(c, "MAIL FROM:<a@b.c>\r\nRCPT TO:<x@y.z>\r\nDATA\r\n")
	expect(t, r, "250")
	expect(t, r, "250")
	expect(t, r, "354")
	fmt.Fprintf(c, "%s\r\n.\r\n", strings.Repeat("x", 500))
	expect(t, r, "552")
	// session must still be usable
	fmt.Fprintf(c, "NOOP\r\n")
	expect(t, r, "250")
	if len(*msgs) != 0 {
		t.Errorf("oversized message was stored")
	}
}
