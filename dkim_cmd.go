package main

import (
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const dkimUsage = `usage: bsmtp dkim <command> [options]

Commands:
  keygen -domain D [-selector S] [-type rsa|ed25519] [-bits N] [-force]
                         create <dkim dir>/D.toml with a new key, print its DNS record
  dns    [-domain D]     print the DNS TXT records to publish
  check  [-domain D]     load the key files and compare them with the published DNS records

Every command accepts -config <file> (default bsmtp.toml).
After adding or changing key files, reload a running server with: kill -HUP <pid>
`

// dkimCommand implements `bsmtp dkim ...` and returns the exit code.
func dkimCommand(args []string, stdout, stderr io.Writer) int {
	return dkimCommandWith(args, stdout, stderr, net.DefaultResolver.LookupTXT)
}

type txtLookup func(ctx context.Context, name string) ([]string, error)

func dkimCommandWith(args []string, stdout, stderr io.Writer, lookupTXT txtLookup) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "help" {
		fmt.Fprint(stderr, dkimUsage)
		return 2
	}
	sub := args[0]
	fs := flag.NewFlagSet("bsmtp dkim "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", defaultConfigPath, "path to the configuration file")
	domain := fs.String("domain", "", "signing domain")
	var selector, keyType string
	var bits int
	var force bool
	switch sub {
	case "keygen":
		fs.StringVar(&selector, "selector", "bsmtp"+time.Now().Format("200601"), "DKIM selector")
		fs.StringVar(&keyType, "type", "rsa", "key type: rsa or ed25519")
		fs.IntVar(&bits, "bits", 2048, "RSA key size")
		fs.BoolVar(&force, "force", false, "overwrite an existing file")
	case "dns", "check":
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", sub, dkimUsage)
		return 2
	}
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}

	explicit := false
	fs.Visit(func(f *flag.Flag) { explicit = explicit || f.Name == "config" })
	cfg, err := loadConfig(*configPath, explicit)
	if err != nil && !(errors.Is(err, os.ErrNotExist) && !explicit) {
		fmt.Fprintf(stderr, "config %s: %v\n", *configPath, err)
		return 1
	}
	dir := cfg.DKIM.Dir
	if dir == "" {
		fmt.Fprintln(stderr, "dkim.dir is empty in the configuration: signing is disabled")
		return 1
	}

	if sub == "keygen" {
		if *domain == "" {
			fmt.Fprintln(stderr, "keygen needs -domain")
			return 2
		}
		k, path, err := dkimKeygen(dir, strings.ToLower(*domain), selector, keyType, bits, force)
		if err != nil {
			fmt.Fprintln(stderr, "error:", err)
			return 1
		}
		fmt.Fprintf(stdout, "created %s (%s, selector %s)\n\n", path, k.Algorithm(), k.Selector)
		fmt.Fprintln(stdout, "Publish this DNS record, then run `bsmtp dkim check` and reload the server (kill -HUP):")
		fmt.Fprintln(stdout)
		printDNS(stdout, k)
		return 0
	}

	ks, err := LoadDKIM(dir)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}
	var keys []*DKIMKey
	if *domain != "" {
		k := ks.Get(*domain)
		if k == nil {
			fmt.Fprintf(stderr, "no key file for %s in %s\n", *domain, dir)
			return 1
		}
		keys = []*DKIMKey{k}
	} else {
		for _, d := range ks.Domains() {
			keys = append(keys, ks.Get(d))
		}
	}
	if len(keys) == 0 {
		fmt.Fprintf(stderr, "no key files in %s (create one with: bsmtp dkim keygen -domain example.com)\n", dir)
		return 1
	}

	if sub == "dns" {
		for i, k := range keys {
			if i > 0 {
				fmt.Fprintln(stdout)
			}
			printDNS(stdout, k)
		}
		return 0
	}

	failed := 0
	for _, k := range keys {
		ok, msg := checkDNS(k, lookupTXT)
		status := "OK  "
		if !ok {
			status = "FAIL"
			failed++
		}
		extra := ""
		if k.Subdomains {
			extra = ", also subdomains"
		}
		fmt.Fprintf(stdout, "%s %-30s %s (%s%s): %s\n", status, k.Domain, k.DNSName(), k.Algorithm(), extra, msg)
	}
	if failed > 0 {
		return 1
	}
	return 0
}

// checkDNS compares the published TXT record with the local key.
func checkDNS(k *DKIMKey, lookupTXT txtLookup) (bool, string) {
	want, err := k.DNSRecord()
	if err != nil {
		return false, err.Error()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	txts, err := lookupTXT(ctx, k.DNSName())
	if err != nil {
		var dnsErr *net.DNSError
		if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
			return false, "no TXT record published"
		}
		return false, "DNS lookup failed: " + err.Error()
	}
	wantP := dkimTag(want, "p")
	for _, txt := range txts {
		if !strings.Contains(txt, "p=") {
			continue
		}
		if p := dkimTag(txt, "p"); p == wantP {
			if t := dkimTag(txt, "t"); strings.Contains(t, "y") {
				return true, "published (test mode t=y: receivers may ignore failures)"
			}
			return true, "published key matches"
		} else if p == "" {
			return false, "published record has an empty p= (key revoked)"
		}
		return false, "published key does NOT match the private key"
	}
	return false, "TXT record found but it is not a DKIM key"
}

// dkimTag returns a tag value from a DKIM tag list, whitespace removed.
func dkimTag(rec, name string) string {
	for _, part := range strings.Split(rec, ";") {
		k, v, ok := strings.Cut(part, "=")
		if ok && strings.TrimSpace(k) == name {
			return strings.Join(strings.Fields(v), "")
		}
	}
	return ""
}

// printDNS prints the record in zone-file form, split into 255-byte strings.
func printDNS(w io.Writer, k *DKIMKey) {
	rec, err := k.DNSRecord()
	if err != nil {
		fmt.Fprintf(w, "; %s: %v\n", k.Domain, err)
		return
	}
	var parts []string
	for len(rec) > 255 {
		parts = append(parts, rec[:255])
		rec = rec[255:]
	}
	parts = append(parts, rec)
	fmt.Fprintf(w, "%s. IN TXT ( \"%s\" )\n", k.DNSName(), strings.Join(parts, "\"\n    \""))
}

// dkimKeygen writes <dir>/<domain>.toml with a new key and commented
// defaults, readable by its owner only.
func dkimKeygen(dir, domain, selector, keyType string, bits int, force bool) (*DKIMKey, string, error) {
	if !validDomain(domain) || !strings.Contains(domain, ".") {
		return nil, "", fmt.Errorf("invalid domain %q", domain)
	}
	if !validDomain(selector) {
		return nil, "", fmt.Errorf("invalid selector %q", selector)
	}
	var key crypto.Signer
	var err error
	switch keyType {
	case "rsa":
		if bits < 1024 {
			return nil, "", errors.New("RSA keys must be at least 1024 bits (2048 recommended)")
		}
		key, err = rsa.GenerateKey(rand.Reader, bits)
	case "ed25519":
		_, key, err = ed25519.GenerateKey(rand.Reader)
	default:
		return nil, "", fmt.Errorf("unknown key type %q (rsa or ed25519)", keyType)
	}
	if err != nil {
		return nil, "", err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, "", err
	}
	pemKey := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, "", err
	}
	path := filepath.Join(dir, domain+".toml")
	flags := os.O_WRONLY | os.O_CREATE | os.O_EXCL
	if force {
		flags = os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if errors.Is(err, os.ErrExist) {
		return nil, "", fmt.Errorf("%s already exists (use -force to replace the key)", path)
	}
	if err != nil {
		return nil, "", err
	}
	fmt.Fprintf(f, dkimFileTemplate, domain, time.Now().Format(time.DateOnly), selector,
		quoteList(defaultDKIMHeaders), quoteList(defaultDKIMOversign), pemKey)
	if err := f.Close(); err != nil {
		return nil, "", err
	}
	os.Chmod(path, 0o600)
	k, err := loadDKIMFile(dir, domain+".toml")
	return k, path, err
}

func quoteList(l []string) string {
	q := make([]string, len(l))
	for i, s := range l {
		q[i] = fmt.Sprintf("%q", s)
	}
	var b strings.Builder
	line := 0
	for i, s := range q {
		if i > 0 {
			b.WriteString(",")
			if line+len(s) > 60 {
				b.WriteString("\n#   ")
				line = 0
			} else {
				b.WriteString(" ")
			}
		}
		b.WriteString(s)
		line += len(s) + 2
	}
	return b.String()
}

const dkimFileTemplate = `# DKIM signing for messages with From: ...@%[1]s
# Generated by bsmtp dkim keygen on %[2]s.
#
# The public key must be published in DNS as a TXT record at
#   %[3]s._domainkey.%[1]s
# Print it with: bsmtp dkim dns -domain %[1]s
# Keep this file private (chmod 600): it contains the private key.

# Selector: the DNS label of the key. To rotate the key, create a new
# selector, publish it, switch to it, and remove the old record days later.
selector = "%[3]s"

# Header/body canonicalization: relaxed/relaxed survives the line
# rewrapping and whitespace changes some relays do; simple is stricter.
canonicalization = "relaxed/relaxed"

# Header fields signed when present in the message ("From" is required).
# headers = [%[4]s]

# Header fields signed once more than they appear, so nobody can add one
# (e.g. a second From: or Subject:) without breaking the signature.
# oversign = [%[5]s]

# Signature validity (x= tag). 0 = no expiration. If set, keep it longer
# than the queue retries last, e.g. "168h" (7 days).
expiration = "0s"

# Agent identifier (i= tag), optional: an address in %[1]s or a subdomain.
# identity = "@%[1]s"

# Also sign messages whose From: is in a subdomain (news.%[1]s, ...)
# with this key, as d=%[1]s. DMARC relaxed alignment accepts this.
subdomains = false

# The private key (RSA or Ed25519, PEM). Alternatively remove it and set
# private_key_file = "keys/%[1]s.pem" (relative to this directory).
private_key = """
%[6]s"""
`
