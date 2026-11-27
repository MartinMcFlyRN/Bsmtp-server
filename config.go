package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

// version is the bsmtp version. Override at build time with:
//
//	go build -ldflags "-X main.version=1.2.3"
var version = "0.6.0"

// FileConfig mirrors the TOML configuration file.
type FileConfig struct {
	Server   ServerSection   `toml:"server"`
	Queue    QueueSection    `toml:"queue"`
	Rate     RateSection     `toml:"rate"`
	Delivery DeliverySection `toml:"delivery"`
	DKIM     DKIMSection     `toml:"dkim"`
}

type DKIMSection struct {
	Dir     string `toml:"dir"`     // one <domain>.toml per signing domain; "" disables signing
	Require bool   `toml:"require"` // reject messages whose From: domain has no key
}

type ServerSection struct {
	Listen         string        `toml:"listen"`
	Hostname       string        `toml:"hostname"`
	Allow          []string      `toml:"allow"`
	ShowVersion    bool          `toml:"show_version"`
	MaxMessageSize int64         `toml:"max_message_size"`
	MaxRecipients  int           `toml:"max_recipients"`
	ReadTimeout    time.Duration `toml:"read_timeout"`
	TLSCert        string        `toml:"tls_cert"`
	TLSKey         string        `toml:"tls_key"`
}

type QueueSection struct {
	Dir           string        `toml:"dir"`
	Workers       int           `toml:"workers"`
	ActiveLimit   int           `toml:"active_limit"`
	Fsync         bool          `toml:"fsync"`
	MaxRetries    int           `toml:"max_retries"`
	RetryDelay    time.Duration `toml:"retry_delay"`
	MaxRetryDelay time.Duration `toml:"max_retry_delay"`
}

type RateSection struct {
	Global  int            `toml:"global"`
	Domain  int            `toml:"domain"`
	Domains map[string]int `toml:"domains"`
}

type DeliverySection struct {
	Port           int            `toml:"port"`
	DialTimeout    time.Duration  `toml:"dial_timeout"`
	Timeout        time.Duration  `toml:"timeout"`
	MaxConnections int            `toml:"max_connections"`
	Connections    map[string]int `toml:"connections"`
	MaxPerConn     int            `toml:"max_messages_per_connection"`
	IdleTimeout    time.Duration  `toml:"idle_timeout"`
	ThrottlePause  time.Duration  `toml:"throttle_pause"`
}

func defaultConfig() FileConfig {
	return FileConfig{
		Server: ServerSection{
			Listen:         ":2525",
			Hostname:       defaultHostname(),
			Allow:          []string{"127.0.0.0/8", "::1/128"},
			ShowVersion:    true,
			MaxMessageSize: 25 << 20,
			MaxRecipients:  100,
			ReadTimeout:    5 * time.Minute,
		},
		Queue: QueueSection{
			Dir:           "queue",
			Workers:       10,
			ActiveLimit:   10000,
			Fsync:         true,
			MaxRetries:    5,
			RetryDelay:    10 * time.Minute,
			MaxRetryDelay: 4 * time.Hour,
		},
		Delivery: DeliverySection{
			Port:           25,
			DialTimeout:    30 * time.Second,
			Timeout:        5 * time.Minute,
			MaxConnections: 2,
			MaxPerConn:     50,
			IdleTimeout:    15 * time.Second,
			ThrottlePause:  5 * time.Minute,
		},
		DKIM: DKIMSection{Dir: "dkim"},
	}
}

// loadConfig reads path on top of the defaults. If the file does not
// exist and mustExist is false, the defaults are returned.
func loadConfig(path string, mustExist bool) (FileConfig, error) {
	cfg := defaultConfig()
	md, err := toml.DecodeFile(path, &cfg)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !mustExist {
			return cfg, os.ErrNotExist
		}
		return cfg, err
	}
	if und := md.Undecoded(); len(und) > 0 {
		keys := make([]string, len(und))
		for i, k := range und {
			keys[i] = k.String()
		}
		return cfg, fmt.Errorf("unknown keys: %s", strings.Join(keys, ", "))
	}
	return cfg, cfg.validate()
}

func (c *FileConfig) validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	check(c.Server.Listen != "", "server.listen is required")
	check(c.Server.Hostname != "", "server.hostname is required")
	check(c.Server.MaxMessageSize > 0, "server.max_message_size must be > 0")
	check(c.Server.MaxRecipients > 0, "server.max_recipients must be > 0")
	check((c.Server.TLSCert == "") == (c.Server.TLSKey == ""), "server.tls_cert and server.tls_key must be set together")
	check(c.Queue.Dir != "", "queue.dir is required")
	check(c.Queue.Workers > 0, "queue.workers must be > 0")
	check(c.Queue.ActiveLimit > 0, "queue.active_limit must be > 0")
	check(c.Queue.MaxRetries >= 0, "queue.max_retries must be >= 0")
	check(c.Queue.RetryDelay > 0, "queue.retry_delay must be > 0")
	check(c.Queue.MaxRetryDelay >= c.Queue.RetryDelay, "queue.max_retry_delay must be >= queue.retry_delay")
	check(c.Rate.Global >= 0, "rate.global must be >= 0")
	check(c.Rate.Domain >= 0, "rate.domain must be >= 0")
	for d, n := range c.Rate.Domains {
		check(n >= 0, "rate.domains.%q must be >= 0", d)
	}
	check(c.Delivery.Port > 0 && c.Delivery.Port < 65536, "delivery.port is invalid")
	check(c.Delivery.MaxConnections >= 0, "delivery.max_connections must be >= 0")
	for d, n := range c.Delivery.Connections {
		check(n >= 0, "delivery.connections.%q must be >= 0", d)
	}
	check(c.Delivery.MaxPerConn >= 1, "delivery.max_messages_per_connection must be >= 1")
	check(c.Delivery.IdleTimeout >= 0, "delivery.idle_timeout must be >= 0")
	check(c.Delivery.ThrottlePause >= 0, "delivery.throttle_pause must be >= 0")
	check(c.DKIM.Dir != "" || !c.DKIM.Require, "dkim.require needs dkim.dir")
	if _, err := parseNets(c.Server.Allow); err != nil {
		errs = append(errs, fmt.Errorf("server.allow: %w", err))
	}
	return errors.Join(errs...)
}

// serverConfig builds the SMTP listener configuration.
func (c *FileConfig) serverConfig() (Config, error) {
	nets, err := parseNets(c.Server.Allow)
	if err != nil {
		return Config{}, err
	}
	sc := Config{
		Addr:           c.Server.Listen,
		Hostname:       c.Server.Hostname,
		MaxMessageSize: c.Server.MaxMessageSize,
		MaxRecipients:  c.Server.MaxRecipients,
		ReadTimeout:    c.Server.ReadTimeout,
		AllowedNets:    nets,
		ShowVersion:    c.Server.ShowVersion,
	}
	if c.Server.TLSCert != "" {
		cert, err := tls.LoadX509KeyPair(c.Server.TLSCert, c.Server.TLSKey)
		if err != nil {
			return Config{}, fmt.Errorf("loading TLS key pair: %w", err)
		}
		sc.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	return sc, nil
}

func (c *FileConfig) queueConfig() QueueConfig {
	rates := make(map[string]int, len(c.Rate.Domains))
	for d, n := range c.Rate.Domains {
		rates[strings.ToLower(d)] = n
	}
	conns := make(map[string]int, len(c.Delivery.Connections))
	for d, n := range c.Delivery.Connections {
		conns[strings.ToLower(d)] = n
	}
	return QueueConfig{
		Dir:           c.Queue.Dir,
		GlobalPerHour: c.Rate.Global,
		DomainPerHour: c.Rate.Domain,
		DomainRates:   rates,
		MaxRetries:    c.Queue.MaxRetries,
		RetryDelay:    c.Queue.RetryDelay,
		MaxRetryDelay: c.Queue.MaxRetryDelay,
		Workers:       c.Queue.Workers,
		ActiveLimit:   c.Queue.ActiveLimit,
		Fsync:         c.Queue.Fsync,
		DomainConns:   c.Delivery.MaxConnections,
		DomainConnMax: conns,
		ThrottlePause: c.Delivery.ThrottlePause,
	}
}

func (c *FileConfig) deliverer() *Deliverer {
	return &Deliverer{
		Hostname:    c.Server.Hostname,
		Port:        fmt.Sprint(c.Delivery.Port),
		DialTimeout: c.Delivery.DialTimeout,
		Timeout:     c.Delivery.Timeout,
		MaxPerConn:  c.Delivery.MaxPerConn,
		IdleTimeout: c.Delivery.IdleTimeout,
	}
}

func (c *FileConfig) rateSummary() string {
	doms := make([]string, 0, len(c.Rate.Domains))
	for d, n := range c.Rate.Domains {
		doms = append(doms, fmt.Sprintf("%s=%s", d, rateStr(n)))
	}
	sort.Strings(doms)
	s := fmt.Sprintf("global %s, per-domain %s", rateStr(c.Rate.Global), rateStr(c.Rate.Domain))
	if len(doms) > 0 {
		s += " (" + strings.Join(doms, ", ") + ")"
	}
	conns := make([]string, 0, len(c.Delivery.Connections))
	for d, n := range c.Delivery.Connections {
		conns = append(conns, fmt.Sprintf("%s=%s", d, connStr(n)))
	}
	sort.Strings(conns)
	s += fmt.Sprintf("; connections per domain %s", connStr(c.Delivery.MaxConnections))
	if len(conns) > 0 {
		s += " (" + strings.Join(conns, ", ") + ")"
	}
	return s
}

func connStr(n int) string {
	if n <= 0 {
		return "unlimited"
	}
	return fmt.Sprint(n)
}

func defaultHostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "localhost"
	}
	return h
}

func rateStr(n int) string {
	if n <= 0 {
		return "unlimited"
	}
	return fmt.Sprintf("%d/h", n)
}

// parseNets parses CIDRs or bare IPs; ["any"] means everyone (nil).
func parseNets(list []string) ([]*net.IPNet, error) {
	if len(list) == 1 && strings.TrimSpace(list[0]) == "any" {
		return nil, nil
	}
	var nets []*net.IPNet
	for _, part := range list {
		part = strings.TrimSpace(part)
		if !strings.Contains(part, "/") {
			if strings.Contains(part, ":") {
				part += "/128"
			} else {
				part += "/32"
			}
		}
		_, n, err := net.ParseCIDR(part)
		if err != nil {
			return nil, err
		}
		nets = append(nets, n)
	}
	if len(nets) == 0 {
		return nil, errors.New(`no networks given (use ["any"] to allow everyone)`)
	}
	return nets, nil
}
