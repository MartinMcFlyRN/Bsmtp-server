package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/smtp"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DeliveryError describes a failed delivery attempt.
type DeliveryError struct {
	Permanent bool   // 5xx or unrecoverable: do not retry
	Throttle  bool   // the domain is pushing back (421) or unreachable: pause it
	Code      int    // SMTP reply code, 0 if no reply was received
	MX        string // host that produced the error
	Msg       string
}

func (e *DeliveryError) Error() string {
	var b strings.Builder
	if e.MX != "" {
		fmt.Fprintf(&b, "%s: ", e.MX)
	}
	if e.Code != 0 {
		fmt.Fprintf(&b, "%d ", e.Code)
	}
	b.WriteString(e.Msg)
	return b.String()
}

// Resolver is the subset of *net.Resolver used for delivery.
type Resolver interface {
	LookupMX(ctx context.Context, name string) ([]*net.MX, error)
	LookupHost(ctx context.Context, host string) ([]string, error)
}

// Deliverer sends messages directly to the recipient's MX hosts, reusing
// connections: after a delivery the connection is kept open for the same
// destination domain, up to MaxPerConn messages, and closed after
// IdleTimeout without use. How many connections a domain gets at once is
// decided by the queue (one per delivery in progress).
type Deliverer struct {
	Hostname    string        // name used in EHLO
	Port        string        // destination port, normally "25"
	Resolver    Resolver      // defaults to net.DefaultResolver
	DialTimeout time.Duration // per-connection dial timeout
	Timeout     time.Duration // max duration of one SMTP transaction
	MaxPerConn  int           // messages per connection, <= 1 disables reuse
	IdleTimeout time.Duration // close unused connections after this, 0 disables reuse

	mu     sync.Mutex
	idle   map[string][]*mxConn // by destination domain, most recently used last
	closed bool
	reaper sync.Once
	stop   chan struct{}

	dials  atomic.Int64 // connections opened
	reuses atomic.Int64 // deliveries over an already open connection
}

// mxConn is an open SMTP session with a remote MX.
type mxConn struct {
	host   string
	conn   net.Conn
	c      *smtp.Client
	sent   int       // messages delivered over this connection
	idleAt time.Time // when it was returned to the pool
}

func (d *Deliverer) Deliver(ctx context.Context, it *Item, data []byte) error {
	// 1. an open connection to the domain, checked with RSET
	for {
		mc := d.takeIdle(it.Domain)
		if mc == nil {
			break
		}
		mc.conn.SetDeadline(time.Now().Add(d.Timeout))
		if err := mc.c.Reset(); err != nil {
			mc.c.Close() // closed by the server while idle: open a new one
			continue
		}
		d.reuses.Add(1)
		err := d.send(mc, it, data)
		d.release(it.Domain, mc, err)
		return err
	}

	// 2. a new connection, trying MX hosts in preference order
	hosts, err := d.mxHosts(ctx, it.Domain)
	if err != nil {
		return err
	}
	var lastErr error
	for _, h := range hosts {
		mc, err := d.dial(ctx, h)
		if err != nil {
			lastErr = err
			// An SMTP reply (e.g. a 421 or 554 banner) is authoritative;
			// only connection-level failures fall through to the next MX.
			var de *DeliveryError
			if errors.As(err, &de) && de.Code != 0 {
				return err
			}
			continue
		}
		err = d.send(mc, it, data)
		d.release(it.Domain, mc, err)
		return err
	}
	return lastErr
}

func (d *Deliverer) dial(ctx context.Context, host string) (mc *mxConn, err error) {
	defer func() {
		if err != nil {
			err = classify(err, host)
		}
	}()
	dialer := net.Dialer{Timeout: d.DialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, d.Port))
	if err != nil {
		return nil, err
	}
	d.dials.Add(1)
	conn.SetDeadline(time.Now().Add(d.Timeout))

	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := c.Hello(d.Hostname); err != nil {
		c.Close()
		return nil, err
	}
	if ok, _ := c.Extension("STARTTLS"); ok {
		// Opportunistic TLS between MTAs: encrypt when offered, but don't
		// require a valid certificate (as most MTAs do without MTA-STS/DANE).
		if err := c.StartTLS(&tls.Config{ServerName: host, InsecureSkipVerify: true}); err != nil {
			c.Close()
			return nil, err
		}
	}
	return &mxConn{host: host, conn: conn, c: c}, nil
}

// send runs one MAIL/RCPT/DATA transaction.
func (d *Deliverer) send(mc *mxConn, it *Item, data []byte) (err error) {
	defer func() {
		if err != nil {
			err = classify(err, mc.host)
		}
	}()
	mc.conn.SetDeadline(time.Now().Add(d.Timeout))
	if err := mc.c.Mail(it.From); err != nil {
		return err
	}
	if err := mc.c.Rcpt(it.To); err != nil {
		return err
	}
	w, err := mc.c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	mc.sent++
	return nil
}

// release returns a connection to the pool, or closes it when it is
// broken, the server is closing it (421), or it has sent enough.
func (d *Deliverer) release(domain string, mc *mxConn, err error) {
	var de *DeliveryError
	switch {
	case errors.As(err, &de) && (de.Code == 0 || de.Code == 421):
		mc.c.Close() // broken or being closed by the server
		return
	case d.MaxPerConn <= 1 || d.IdleTimeout <= 0 || mc.sent >= d.MaxPerConn:
		d.quit(mc)
		return
	}
	// After a rejected transaction the connection stays usable: the next
	// user sends RSET first.
	mc.idleAt = time.Now()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		d.quit(mc)
		return
	}
	if d.idle == nil {
		d.idle = make(map[string][]*mxConn)
	}
	d.idle[domain] = append(d.idle[domain], mc)
	d.mu.Unlock()
	d.reaper.Do(func() {
		d.stop = make(chan struct{})
		go d.reap(d.stop)
	})
}

// takeIdle returns the most recently used open connection for a domain.
func (d *Deliverer) takeIdle(domain string) *mxConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	conns := d.idle[domain]
	for len(conns) > 0 {
		mc := conns[len(conns)-1]
		conns = conns[:len(conns)-1]
		if time.Since(mc.idleAt) < d.IdleTimeout {
			d.setIdle(domain, conns)
			return mc
		}
		go d.quit(mc) // expired
	}
	d.setIdle(domain, conns)
	return nil
}

func (d *Deliverer) setIdle(domain string, conns []*mxConn) {
	if len(conns) == 0 {
		delete(d.idle, domain)
	} else {
		d.idle[domain] = conns
	}
}

// reap closes connections idle for longer than IdleTimeout.
func (d *Deliverer) reap(stop chan struct{}) {
	tick := time.NewTicker(max(d.IdleTimeout/4, 10*time.Millisecond))
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		var expired []*mxConn
		d.mu.Lock()
		for domain, conns := range d.idle {
			kept := conns[:0]
			for _, mc := range conns {
				if time.Since(mc.idleAt) >= d.IdleTimeout {
					expired = append(expired, mc)
				} else {
					kept = append(kept, mc)
				}
			}
			d.setIdle(domain, kept)
		}
		d.mu.Unlock()
		for _, mc := range expired {
			d.quit(mc)
		}
	}
}

// quit ends a session politely.
func (d *Deliverer) quit(mc *mxConn) {
	mc.conn.SetDeadline(time.Now().Add(5 * time.Second))
	if mc.c.Quit() != nil {
		mc.c.Close()
	}
}

// OpenConns returns the number of idle connections per domain.
func (d *Deliverer) OpenConns() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	m := make(map[string]int, len(d.idle))
	for domain, conns := range d.idle {
		m[domain] = len(conns)
	}
	return m
}

// Close ends all idle sessions. Deliveries still running close their
// connection when they finish.
func (d *Deliverer) Close() {
	d.mu.Lock()
	d.closed = true
	idle := d.idle
	d.idle = nil
	stop := d.stop
	d.mu.Unlock()
	if stop != nil {
		close(stop)
	}
	for _, conns := range idle {
		for _, mc := range conns {
			d.quit(mc)
		}
	}
}

func (d *Deliverer) resolver() Resolver {
	if d.Resolver != nil {
		return d.Resolver
	}
	return net.DefaultResolver
}

// mxHosts returns the hosts to try, in preference order (RFC 5321 §5.1).
func (d *Deliverer) mxHosts(ctx context.Context, domain string) ([]string, error) {
	r := d.resolver()
	mxs, err := r.LookupMX(ctx, domain)
	var dnsErr *net.DNSError
	if err != nil && !(errors.As(err, &dnsErr) && dnsErr.IsNotFound) {
		return nil, &DeliveryError{Throttle: true, Msg: "MX lookup failed: " + err.Error()}
	}
	if len(mxs) == 1 && (mxs[0].Host == "." || mxs[0].Host == "") {
		return nil, &DeliveryError{Permanent: true, Msg: "domain does not accept mail (null MX)"}
	}
	if len(mxs) == 0 {
		// no MX: fall back to the domain's address records (implicit MX)
		if _, err := r.LookupHost(ctx, domain); err != nil {
			if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
				return nil, &DeliveryError{Permanent: true, Msg: "domain not found"}
			}
			return nil, &DeliveryError{Throttle: true, Msg: "host lookup failed: " + err.Error()}
		}
		return []string{domain}, nil
	}
	hosts := make([]string, 0, len(mxs))
	for _, mx := range mxs { // already sorted by preference
		hosts = append(hosts, strings.TrimSuffix(mx.Host, "."))
	}
	return hosts, nil
}

// classify converts an error into a *DeliveryError: 5xx replies are
// permanent, 4xx replies and network errors are temporary. 421 replies and
// network errors also mean the domain should be paused.
func classify(err error, host string) error {
	var de *DeliveryError
	if errors.As(err, &de) {
		return de
	}
	var te *textproto.Error
	if errors.As(err, &te) {
		return &DeliveryError{Permanent: te.Code >= 500, Throttle: te.Code == 421, Code: te.Code, MX: host, Msg: te.Msg}
	}
	return &DeliveryError{Throttle: true, MX: host, Msg: err.Error()}
}
