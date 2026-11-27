package main

import (
	"bytes"
	"crypto"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/mail"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/emersion/go-msgauth/dkim"
)

// DKIM signing. Every file dkim/<domain>.toml holds the key and settings
// for one signing domain. A message is signed with the key of the domain
// in its From: header (what DMARC aligns with), or of a parent domain whose
// file has subdomains = true. Signing happens once per message, when it is
// accepted, before it is split into per-recipient queue entries.

// DKIMFile mirrors one dkim/<domain>.toml file.
type DKIMFile struct {
	Selector         string        `toml:"selector"`
	PrivateKey       string        `toml:"private_key"`      // PEM, inline
	PrivateKeyFile   string        `toml:"private_key_file"` // or a PEM file, relative to the dkim dir
	Canonicalization string        `toml:"canonicalization"` // header/body: relaxed or simple
	Headers          []string      `toml:"headers"`          // signed when present
	Oversign         []string      `toml:"oversign"`         // signed once more, so they can't be added
	Expiration       time.Duration `toml:"expiration"`       // x= tag, 0 = never expires
	Identity         string        `toml:"identity"`         // i= tag, optional
	Subdomains       bool          `toml:"subdomains"`       // also sign for From: @sub.<domain>
}

var defaultDKIMHeaders = []string{
	"From", "Reply-To", "Subject", "Date", "To", "Cc",
	"Message-ID", "In-Reply-To", "References",
	"MIME-Version", "Content-Type", "Content-Transfer-Encoding", "Content-Disposition",
	"List-Id", "List-Unsubscribe", "List-Unsubscribe-Post", "Feedback-ID",
}

var defaultDKIMOversign = []string{
	"From", "Reply-To", "Subject", "Date", "To", "Cc",
	"List-Unsubscribe", "List-Unsubscribe-Post",
}

// DKIMKey is a loaded, validated signing configuration.
type DKIMKey struct {
	Domain     string
	Selector   string
	Signer     crypto.Signer
	HeaderCan  dkim.Canonicalization
	BodyCan    dkim.Canonicalization
	Headers    []string
	Oversign   []string
	Expiration time.Duration
	Identity   string
	Subdomains bool
	File       string
}

// Algorithm returns the a= tag: rsa-sha256 or ed25519-sha256.
func (k *DKIMKey) Algorithm() string {
	if _, ok := k.Signer.Public().(ed25519.PublicKey); ok {
		return "ed25519-sha256"
	}
	return "rsa-sha256"
}

// DNSName is where the public key must be published.
func (k *DKIMKey) DNSName() string { return k.Selector + "._domainkey." + k.Domain }

// DNSRecord is the TXT record value for the public key.
func (k *DKIMKey) DNSRecord() (string, error) { return dkimDNSRecord(k.Signer.Public()) }

func dkimDNSRecord(pub crypto.PublicKey) (string, error) {
	switch p := pub.(type) {
	case *rsa.PublicKey:
		der, err := x509.MarshalPKIXPublicKey(p)
		if err != nil {
			return "", err
		}
		return "v=DKIM1; k=rsa; p=" + base64.StdEncoding.EncodeToString(der), nil
	case ed25519.PublicKey:
		return "v=DKIM1; k=ed25519; p=" + base64.StdEncoding.EncodeToString(p), nil
	}
	return "", fmt.Errorf("unsupported key type %T", pub)
}

// DKIMKeys is the set of signing domains, loaded from a directory.
type DKIMKeys struct {
	Dir  string
	keys map[string]*DKIMKey // lowercase domain
}

// LoadDKIM reads every *.toml file in dir. A missing directory is an
// empty set. All errors are reported together.
func LoadDKIM(dir string) (*DKIMKeys, error) {
	ks := &DKIMKeys{Dir: dir, keys: map[string]*DKIMKey{}}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return ks, nil
	}
	if err != nil {
		return nil, err
	}
	var errs []error
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".toml") {
			continue
		}
		k, err := loadDKIMFile(dir, e.Name())
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", filepath.Join(dir, e.Name()), err))
			continue
		}
		ks.keys[k.Domain] = k
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return ks, nil
}

func loadDKIMFile(dir, name string) (*DKIMKey, error) {
	path := filepath.Join(dir, name)
	domain := strings.ToLower(strings.TrimSuffix(name, ".toml"))
	if !validDomain(domain) {
		return nil, fmt.Errorf("file name must be <domain>.toml, %q is not a domain", domain)
	}
	var f DKIMFile
	md, err := toml.DecodeFile(path, &f)
	if err != nil {
		return nil, err
	}
	if und := md.Undecoded(); len(und) > 0 {
		keys := make([]string, len(und))
		for i, k := range und {
			keys[i] = k.String()
		}
		return nil, fmt.Errorf("unknown keys: %s", strings.Join(keys, ", "))
	}
	if f.Selector == "" {
		return nil, errors.New("selector is required")
	}
	if !validDomain(f.Selector) {
		return nil, fmt.Errorf("invalid selector %q", f.Selector)
	}

	pemData := []byte(f.PrivateKey)
	keyPath := path
	switch {
	case f.PrivateKey != "" && f.PrivateKeyFile != "":
		return nil, errors.New("set private_key or private_key_file, not both")
	case f.PrivateKeyFile != "":
		keyPath = f.PrivateKeyFile
		if !filepath.IsAbs(keyPath) {
			keyPath = filepath.Join(dir, keyPath)
		}
		if pemData, err = os.ReadFile(keyPath); err != nil {
			return nil, err
		}
	case f.PrivateKey == "":
		return nil, errors.New("private_key or private_key_file is required")
	}
	if st, err := os.Stat(keyPath); err == nil && st.Mode().Perm()&0o077 != 0 {
		log.Printf("dkim: warning: %s contains a private key and is readable by other users (chmod 600 it)", keyPath)
	}
	signer, err := parsePrivateKey(pemData)
	if err != nil {
		return nil, err
	}
	if rk, ok := signer.Public().(*rsa.PublicKey); ok {
		if bits := rk.N.BitLen(); bits < 1024 {
			return nil, fmt.Errorf("RSA key of %d bits is too short (use 2048)", bits)
		} else if bits < 2048 {
			log.Printf("dkim: warning: %s uses a %d-bit RSA key, providers expect 2048", path, bits)
		}
	}

	k := &DKIMKey{
		Domain: domain, Selector: f.Selector, Signer: signer, File: path,
		Headers: f.Headers, Oversign: f.Oversign,
		Expiration: f.Expiration, Identity: f.Identity, Subdomains: f.Subdomains,
	}
	if k.Headers == nil {
		k.Headers = defaultDKIMHeaders
	}
	if k.Oversign == nil {
		k.Oversign = defaultDKIMOversign
	}
	if !containsFold(k.Headers, "From") {
		return nil, errors.New(`headers must include "From"`)
	}
	if k.Expiration < 0 {
		return nil, errors.New("expiration must be >= 0")
	}
	if k.Identity != "" {
		at := strings.LastIndexByte(k.Identity, '@')
		d := strings.ToLower(k.Identity[at+1:])
		if at < 0 || (d != domain && !strings.HasSuffix(d, "."+domain)) {
			return nil, fmt.Errorf("identity %q must be an address in %s or a subdomain", k.Identity, domain)
		}
	}
	c := f.Canonicalization
	if c == "" {
		c = "relaxed/relaxed"
	}
	hc, bc, _ := strings.Cut(c, "/")
	if bc == "" {
		bc = "simple" // RFC 6376: "relaxed" alone means relaxed/simple
	}
	for _, v := range []string{hc, bc} {
		if v != "relaxed" && v != "simple" {
			return nil, fmt.Errorf("canonicalization %q: use relaxed/relaxed, relaxed/simple, simple/relaxed or simple/simple", c)
		}
	}
	k.HeaderCan, k.BodyCan = dkim.Canonicalization(hc), dkim.Canonicalization(bc)
	return k, nil
}

func parsePrivateKey(data []byte) (crypto.Signer, error) {
	block, _ := pem.Decode(bytes.TrimSpace(data))
	if block == nil {
		return nil, errors.New("private key is not in PEM format")
	}
	var key any
	var err error
	switch block.Type {
	case "RSA PRIVATE KEY":
		key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	case "PRIVATE KEY":
		key, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	default:
		return nil, fmt.Errorf("unsupported PEM block %q (want PRIVATE KEY or RSA PRIVATE KEY)", block.Type)
	}
	if err != nil {
		return nil, fmt.Errorf("parsing private key: %w", err)
	}
	switch k := key.(type) {
	case *rsa.PrivateKey:
		return k, nil
	case ed25519.PrivateKey:
		return k, nil
	}
	return nil, fmt.Errorf("unsupported key type %T (use RSA or Ed25519)", key)
}

// Len returns the number of signing domains.
func (ks *DKIMKeys) Len() int { return len(ks.keys) }

// Domains returns the signing domains, sorted.
func (ks *DKIMKeys) Domains() []string {
	ds := make([]string, 0, len(ks.keys))
	for d := range ks.keys {
		ds = append(ds, d)
	}
	sort.Strings(ds)
	return ds
}

// Get returns the key configured for exactly domain.
func (ks *DKIMKeys) Get(domain string) *DKIMKey { return ks.keys[strings.ToLower(domain)] }

// Lookup returns the key for a From: domain: its own file, else the
// nearest parent domain with subdomains = true.
func (ks *DKIMKeys) Lookup(domain string) *DKIMKey {
	domain = strings.ToLower(strings.TrimSuffix(domain, "."))
	if k := ks.keys[domain]; k != nil {
		return k
	}
	for d := domain; ; {
		_, parent, ok := strings.Cut(d, ".")
		if !ok || !strings.Contains(parent, ".") {
			return nil
		}
		if k := ks.keys[parent]; k != nil && k.Subdomains {
			return k
		}
		d = parent
	}
}

// errNoDKIMKey means no file covers the message's From: domain.
var errNoDKIMKey = errors.New("no DKIM key")

// Sign returns msg with a DKIM-Signature header prepended, and the
// signing domain. envelopeFrom is used when the message has no From:.
func (ks *DKIMKeys) Sign(msg []byte, envelopeFrom string) ([]byte, string, error) {
	domain := fromDomain(msg)
	if domain == "" {
		domain = domainOf(envelopeFrom)
	}
	k := ks.Lookup(domain)
	if k == nil {
		return msg, domain, errNoDKIMKey
	}
	sig, err := k.Sign(msg)
	if err != nil {
		return msg, domain, err
	}
	out := make([]byte, 0, len(sig)+len(msg))
	return append(append(out, sig...), msg...), k.Domain, nil
}

// Sign computes the DKIM-Signature header field (with trailing CRLF).
func (k *DKIMKey) Sign(msg []byte) (string, error) {
	present := headerCounts(msg)
	var keys []string
	for _, h := range k.Headers {
		for i := 0; i < present[strings.ToLower(h)]; i++ {
			keys = append(keys, h)
		}
	}
	for _, h := range k.Oversign {
		if containsFold(k.Headers, h) {
			keys = append(keys, h) // one more than present: adding one breaks the signature
		}
	}
	opts := &dkim.SignOptions{
		Domain: k.Domain, Selector: k.Selector, Identifier: k.Identity,
		Signer:                 k.Signer,
		HeaderCanonicalization: k.HeaderCan, BodyCanonicalization: k.BodyCan,
		HeaderKeys: keys,
	}
	if k.Expiration > 0 {
		opts.Expiration = time.Now().Add(k.Expiration)
	}
	s, err := dkim.NewSigner(opts)
	if err != nil {
		return "", err
	}
	if _, err := s.Write(msg); err != nil {
		s.Close()
		return "", err
	}
	if err := s.Close(); err != nil {
		return "", err
	}
	return s.Signature(), nil
}

// fromDomain returns the domain of the first From: address, "" if none.
func fromDomain(msg []byte) string {
	end := bytes.Index(msg, []byte("\r\n\r\n"))
	if end < 0 {
		end = len(msg)
	}
	m, err := mail.ReadMessage(bytes.NewReader(append(msg[:end:end], "\r\n\r\n"...)))
	if err != nil {
		return ""
	}
	raw := m.Header.Get("From")
	if raw == "" {
		return ""
	}
	if addrs, err := mail.ParseAddressList(raw); err == nil && len(addrs) > 0 {
		return domainOf(addrs[0].Address)
	}
	// unparsable: take what follows the last @ up to a delimiter
	at := strings.LastIndexByte(raw, '@')
	if at < 0 {
		return ""
	}
	d := raw[at+1:]
	if i := strings.IndexAny(d, "> \t,;"); i >= 0 {
		d = d[:i]
	}
	return strings.ToLower(d)
}

// headerCounts counts header fields by lowercase name.
func headerCounts(msg []byte) map[string]int {
	counts := map[string]int{}
	for len(msg) > 0 {
		line := msg
		if i := bytes.IndexByte(msg, '\n'); i >= 0 {
			line, msg = msg[:i], msg[i+1:]
		} else {
			msg = nil
		}
		line = bytes.TrimRight(line, "\r")
		if len(line) == 0 {
			break // end of header
		}
		if line[0] == ' ' || line[0] == '\t' {
			continue // folded continuation
		}
		if name, _, ok := bytes.Cut(line, []byte(":")); ok {
			counts[strings.ToLower(string(bytes.TrimSpace(name)))]++
		}
	}
	return counts
}

func containsFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}

func validDomain(s string) bool {
	if s == "" || len(s) > 253 || strings.HasPrefix(s, ".") || strings.HasSuffix(s, ".") || strings.Contains(s, "..") {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '.' || r == '_') {
			return false
		}
	}
	return true
}

// dkimSigner signs accepted messages with the current key set, which can
// be replaced at runtime (SIGHUP).
type dkimSigner struct {
	keys    atomic.Pointer[DKIMKeys]
	require bool     // reject messages no key covers
	warned  sync.Map // domains already logged as unsigned
}

// sign replaces m.Data with the signed message. The returned error is an
// *SMTPError for the client.
func (s *dkimSigner) sign(m *Message) error {
	ks := s.keys.Load()
	if ks == nil {
		return nil
	}
	signed, domain, err := ks.Sign(m.Data, m.From)
	switch {
	case err == nil:
		m.Data = signed
		return nil
	case errors.Is(err, errNoDKIMKey):
		if s.require {
			log.Printf("dkim: rejected message from <%s>: no key for %q", m.From, domain)
			return &SMTPError{Code: 550, Msg: fmt.Sprintf("5.7.1 No DKIM key for sender domain %s", domain)}
		}
		if _, seen := s.warned.LoadOrStore(domain, true); !seen {
			log.Printf("dkim: no key for %q, its messages are sent unsigned (logged once)", domain)
		}
		return nil
	default:
		log.Printf("dkim: signing for %s failed: %v", domain, err)
		return &SMTPError{Code: 451, Msg: "4.3.0 DKIM signing failed, try again later"}
	}
}

// reload loads the directory again; on error the current keys stay.
func (s *dkimSigner) reload(dir string) error {
	ks, err := LoadDKIM(dir)
	if err != nil {
		return err
	}
	s.keys.Store(ks)
	s.warned.Clear()
	return nil
}
