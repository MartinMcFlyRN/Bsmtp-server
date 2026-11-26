package main

import (
	"bufio"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConf(t *testing.T, s string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "bsmtp.toml")
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestExampleConfigLoads(t *testing.T) {
	cfg, err := loadConfig("bsmtp.example.toml", true)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Rate.Global != 20000 || cfg.Rate.Domains["gmail.com"] != 1000 {
		t.Errorf("rates not loaded: %+v", cfg.Rate)
	}
	if cfg.Queue.RetryDelay != 10*time.Minute || cfg.Queue.MaxRetryDelay != 4*time.Hour {
		t.Errorf("durations not loaded: %+v", cfg.Queue)
	}
}

func TestConfigPartialKeepsDefaults(t *testing.T) {
	cfg, err := loadConfig(writeConf(t, "[rate]\nglobal = 500\n[rate.domains]\n\"GMAIL.com\" = 10\n"), true)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Rate.Global != 500 || cfg.Queue.MaxRetries != 5 || cfg.Server.Listen != ":2525" {
		t.Errorf("unexpected config: %+v", cfg)
	}
	if cfg.queueConfig().DomainRates["gmail.com"] != 10 {
		t.Error("domain keys should be lowercased")
	}
}

func TestConfigErrors(t *testing.T) {
	cases := map[string]string{
		"unknown key":    "[rate]\nglobl = 5\n",
		"negative rate":  "[rate]\nglobal = -1\n",
		"bad network":    "[server]\nallow = [\"not-an-ip\"]\n",
		"bad duration":   "[queue]\nretry_delay = \"ten minutes\"\n",
		"tls half set":   "[server]\ntls_cert = \"c.pem\"\n",
		"retry delay gt": "[queue]\nretry_delay = \"5h\"\nmax_retry_delay = \"1h\"\n",
	}
	for name, conf := range cases {
		if _, err := loadConfig(writeConf(t, conf), true); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestBannerVersion(t *testing.T) {
	for _, tc := range []struct {
		show bool
		want string
	}{
		{true, "220 mx.test ESMTP bsmtp " + version + " ready"},
		{false, "220 mx.test ESMTP bsmtp ready"},
	} {
		addr, _ := startTestServer(t, Config{Hostname: "mx.test", ShowVersion: tc.show})
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		line, _ := bufio.NewReader(c).ReadString('\n')
		c.Close()
		if strings.TrimSpace(line) != tc.want {
			t.Errorf("show_version=%v: banner = %q, want %q", tc.show, line, tc.want)
		}
	}
}

func TestShowVersionConfig(t *testing.T) {
	cfg, err := loadConfig(writeConf(t, "[server]\nshow_version = false\n"), true)
	if err != nil {
		t.Fatal(err)
	}
	sc, _ := cfg.serverConfig()
	if sc.ShowVersion {
		t.Error("show_version = false not applied")
	}
	if def := defaultConfig(); !def.Server.ShowVersion {
		t.Error("show_version should default to true")
	}
}
