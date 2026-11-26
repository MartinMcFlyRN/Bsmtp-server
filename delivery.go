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
	"time"
)

// DeliveryError describes a failed delivery attempt.
type DeliveryError struct {
	Permanent bool   // 5xx or unrecoverable: do not retry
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

// Deliverer sends messages directly to the recipient's MX hosts.
type Deliverer struct {
	Hostname    string        // name used in EHLO
	Port        string        // destination port, normally "25"
	Resolver    Resolver      // defaults to net.DefaultResolver
	DialTimeout time.Duration // per-connection dial timeout
	Timeout     time.Duration // total time allowed for one SMTP session
}

func (d *Deliverer) Deliver(ctx context.Context, it *Item, data []byte) error {
	hosts, err := d.mxHosts(ctx, it.Domain)
	if err != nil {
		return err
	}
	var lastErr error
	for _, h := range hosts {
		err := d.deliverTo(ctx, h, it, data)
		if err == nil {
			return nil
		}
		lastErr = err
		// An SMTP reply is authoritative; only connection-level failures
		// fall through to the next MX.
		var de *DeliveryError
		if errors.As(err, &de) && de.Code != 0 {
			return err
		}
	}
	return lastErr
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
		return nil, &DeliveryError{Msg: "MX lookup failed: " + err.Error()}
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
			return nil, &DeliveryError{Msg: "host lookup failed: " + err.Error()}
		}
		return []string{domain}, nil
	}
	hosts := make([]string, 0, len(mxs))
	for _, mx := range mxs { // already sorted by preference
		hosts = append(hosts, strings.TrimSuffix(mx.Host, "."))
	}
	return hosts, nil
}

func (d *Deliverer) deliverTo(ctx context.Context, host string, it *Item, data []byte) (err error) {
	defer func() {
		if err != nil {
			err = classify(err, host)
		}
	}()

	dialer := net.Dialer{Timeout: d.DialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, d.Port))
	if err != nil {
		return err
	}
	conn.SetDeadline(time.Now().Add(d.Timeout))

	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return err
	}
	defer c.Close()

	if err := c.Hello(d.Hostname); err != nil {
		return err
	}
	if ok, _ := c.Extension("STARTTLS"); ok {
		// Opportunistic TLS between MTAs: encrypt when offered, but don't
		// require a valid certificate (as most MTAs do without MTA-STS/DANE).
		if err := c.StartTLS(&tls.Config{ServerName: host, InsecureSkipVerify: true}); err != nil {
			return err
		}
	}
	if err := c.Mail(it.From); err != nil {
		return err
	}
	if err := c.Rcpt(it.To); err != nil {
		return err
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	c.Quit()
	return nil
}

// classify converts an error into a *DeliveryError: 5xx replies are
// permanent, 4xx replies and network errors are temporary.
func classify(err error, host string) error {
	var de *DeliveryError
	if errors.As(err, &de) {
		return de
	}
	var te *textproto.Error
	if errors.As(err, &te) {
		return &DeliveryError{Permanent: te.Code >= 500, Code: te.Code, MX: host, Msg: te.Msg}
	}
	return &DeliveryError{MX: host, Msg: err.Error()}
}
