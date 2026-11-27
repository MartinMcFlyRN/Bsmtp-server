package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"net/smtp"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-msgauth/dkim"
)

const testMsg = "Received: from x\r\n\tby y; Fri, 27 Nov 2026 10:00:00 +0100\r\n" +
	"From: Shop <news@example.com>\r\n" +
	"To: rossi@example.net\r\n" +
	"Subject: Saldi\r\n" +
	"Date: Fri, 27 Nov 2026 10:00:00 +0100\r\n" +
	"Message-ID: <1@example.com>\r\n" +
	"List-Unsubscribe: <https://example.com/u/1>\r\n" +
	"List-Unsubscribe-Post: List-Unsubscribe=One-Click\r\n" +
	"MIME-Version: 1.0\r\n" +
	"Content-Type: text/plain; charset=utf-8\r\n" +
	"\r\n" +
	"Ciao,\r\n.dot line\r\nsconti fino al 50%\r\n"

func writeKeyFile(t *testing.T, dir, domain, extra string, rsaKey bool) *DKIMKey {
	t.Helper()
	var key any
	if rsaKey {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		key = k
	} else {
		_, k, _ := ed25519.GenerateKey(rand.Reader)
		key = k
	}
	der, _ := x509.MarshalPKCS8PrivateKey(key)
	pemKey := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	body := "selector = \"s1\"\n" + extra + "\nprivate_key = \"\"\"\n" + string(pemKey) + "\"\"\"\n"
	if err := os.WriteFile(filepath.Join(dir, domain+".toml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	k, err := loadDKIMFile(dir, domain+".toml")
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// verify checks msg with keys looked up in ks instead of DNS.
func verify(t *testing.T, ks *DKIMKeys, msg []byte) []*dkim.Verification {
	t.Helper()
	vs, err := dkim.VerifyWithOptions(bytes.NewReader(msg), &dkim.VerifyOptions{
		LookupTXT: func(name string) ([]string, error) {
			for _, d := range ks.Domains() {
				if k := ks.Get(d); k.DNSName() == name {
					rec, err := k.DNSRecord()
					return []string{rec}, err
				}
			}
			return nil, &net.DNSError{Err: "not found", Name: name, IsNotFound: true}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return vs
}

func TestDKIMSignAndVerify(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rsa   bool
		extra string
	}{
		{"rsa relaxed", true, ""},
		{"rsa simple", true, `canonicalization = "simple/simple"`},
		{"ed25519", false, `expiration = "168h"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeKeyFile(t, dir, "example.com", tc.extra, tc.rsa)
			ks, err := LoadDKIM(dir)
			if err != nil {
				t.Fatal(err)
			}
			signed, domain, err := ks.Sign([]byte(testMsg), "bounce@other.org")
			if err != nil || domain != "example.com" {
				t.Fatalf("Sign: %q %v", domain, err)
			}
			if !strings.HasPrefix(string(signed), "DKIM-Signature: ") {
				t.Fatalf("signature not prepended:\n%s", signed)
			}
			vs := verify(t, ks, signed)
			if len(vs) != 1 || vs[0].Err != nil || vs[0].Domain != "example.com" {
				t.Fatalf("verification: %+v", vs[0])
			}
			sig := string(signed[:bytes.Index(signed, []byte("Received:"))])
			if strings.Contains(sig, "Received") {
				t.Error("Received must not be signed")
			}
			if !strings.Contains(sig, "List-Unsubscribe-Post") {
				t.Error("List-Unsubscribe-Post must be signed (Gmail/Yahoo one-click)")
			}

			// a second From: added after signing breaks it (oversigning)
			tampered := strings.Replace(string(signed), "To: ", "From: evil@attacker.com\r\nTo: ", 1)
			if vs := verify(t, ks, []byte(tampered)); vs[0].Err == nil {
				t.Error("added From: header still verifies")
			}
			// so does a changed body
			tampered = strings.Replace(string(signed), "50%", "90%", 1)
			if vs := verify(t, ks, []byte(tampered)); vs[0].Err == nil {
				t.Error("changed body still verifies")
			}
		})
	}
}

func TestDKIMLookup(t *testing.T) {
	dir := t.TempDir()
	writeKeyFile(t, dir, "example.com", "subdomains = true", false)
	writeKeyFile(t, dir, "shop.it", "", false)
	ks, err := LoadDKIM(dir)
	if err != nil {
		t.Fatal(err)
	}
	for domain, want := range map[string]string{
		"example.com":          "example.com",
		"EXAMPLE.com":          "example.com",
		"news.example.com":     "example.com",
		"a.b.example.com":      "example.com",
		"shop.it":              "shop.it",
		"news.shop.it":         "", // subdomains = false
		"example.org":          "",
		"notexample.com":       "",
		"com":                  "",
		"news.example.com.":    "example.com",
		"mail.notexample.com":  "",
		"example.com.evil.org": "",
	} {
		got := ""
		if k := ks.Lookup(domain); k != nil {
			got = k.Domain
		}
		if got != want {
			t.Errorf("Lookup(%q) = %q, want %q", domain, got, want)
		}
	}
}

func TestDKIMFromDomain(t *testing.T) {
	for msg, want := range map[string]string{
		"From: a@x.it\r\n\r\nbody":                          "x.it",
		"Subject: s\r\nFrom: \"Rossi, M\" <m@Y.IT>\r\n\r\n": "y.it",
		"From: a@one.it, b@two.it\r\n\r\n":                  "one.it",
		"From: broken <<a@z.it>\r\n\r\n":                    "z.it",
		"Subject: no from\r\n\r\nFrom: a@body.it\r\n":       "",
		"From: a@lf.it\n\nbody":                             "lf.it",
	} {
		if got := fromDomain([]byte(msg)); got != want {
			t.Errorf("fromDomain(%q) = %q, want %q", msg, got, want)
		}
	}
}

func TestDKIMSignerPolicy(t *testing.T) {
	dir := t.TempDir()
	writeKeyFile(t, dir, "example.com", "", false)
	s := &dkimSigner{}
	if err := s.reload(dir); err != nil {
		t.Fatal(err)
	}

	m := &Message{From: "b@example.com", Data: []byte(testMsg)}
	if err := s.sign(m); err != nil || !bytes.HasPrefix(m.Data, []byte("DKIM-Signature:")) {
		t.Fatalf("not signed: %v", err)
	}

	other := "From: a@unknown.org\r\n\r\nhi\r\n"
	m = &Message{From: "a@unknown.org", Data: []byte(other)}
	if err := s.sign(m); err != nil || string(m.Data) != other {
		t.Fatalf("unknown domain: want unsigned pass-through, got %v", err)
	}

	s.require = true
	err := s.sign(&Message{From: "a@unknown.org", Data: []byte(other)})
	var se *SMTPError
	if !errors.As(err, &se) || se.Code != 550 {
		t.Fatalf("require: want 550, got %v", err)
	}
	// no From: header: the envelope sender's domain decides
	m = &Message{From: "a@example.com", Data: []byte("Subject: x\r\n\r\nhi\r\n")}
	if err := s.sign(m); err != nil || !bytes.HasPrefix(m.Data, []byte("DKIM-Signature:")) {
		t.Fatalf("envelope fallback: %v", err)
	}
}

func TestDKIMFileErrors(t *testing.T) {
	_, edKey, _ := ed25519.GenerateKey(rand.Reader)
	der, _ := x509.MarshalPKCS8PrivateKey(edKey)
	key := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	for name, body := range map[string]string{
		"no selector":   `private_key = """` + key + `"""`,
		"no key":        `selector = "s1"`,
		"bad key":       `selector = "s1"` + "\n" + `private_key = "nope"`,
		"unknown key":   `selector = "s1"` + "\nsubdomain = true\n" + `private_key = """` + key + `"""`,
		"bad canon":     `selector = "s1"` + "\ncanonicalization = \"loose\"\n" + `private_key = """` + key + `"""`,
		"no from":       `selector = "s1"` + "\nheaders = [\"Subject\"]\n" + `private_key = """` + key + `"""`,
		"bad identity":  `selector = "s1"` + "\nidentity = \"a@other.org\"\n" + `private_key = """` + key + `"""`,
		"both key srcs": `selector = "s1"` + "\nprivate_key_file = \"k.pem\"\n" + `private_key = """` + key + `"""`,
	} {
		dir := t.TempDir()
		os.WriteFile(filepath.Join(dir, "example.com.toml"), []byte(body), 0o600)
		if _, err := LoadDKIM(dir); err == nil {
			t.Errorf("%s: no error", name)
		}
	}

	// private_key_file relative to the directory
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "k.pem"), []byte(key), 0o600)
	os.WriteFile(filepath.Join(dir, "example.com.toml"), []byte("selector = \"s1\"\nprivate_key_file = \"k.pem\"\n"), 0o600)
	ks, err := LoadDKIM(dir)
	if err != nil || ks.Get("example.com") == nil {
		t.Fatalf("private_key_file: %v", err)
	}
	// missing directory: no keys, no error
	if ks, err := LoadDKIM(filepath.Join(dir, "missing")); err != nil || ks.Len() != 0 {
		t.Errorf("missing dir: %v", err)
	}
}

func TestDKIMKeygenAndCheck(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "bsmtp.toml")
	os.WriteFile(cfgPath, []byte("[dkim]\ndir = \""+filepath.Join(dir, "dkim")+"\"\n"), 0o600)

	var out, errOut bytes.Buffer
	if code := dkimCommand([]string{"keygen", "-config", cfgPath, "-domain", "Example.com", "-selector", "s1"}, &out, &errOut); code != 0 {
		t.Fatalf("keygen exit %d: %s", code, errOut.String())
	}
	path := filepath.Join(dir, "dkim", "example.com.toml")
	if st, err := os.Stat(path); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("key file: %v %v", st.Mode(), err)
	}
	if !strings.Contains(out.String(), `s1._domainkey.example.com. IN TXT ( "v=DKIM1; k=rsa; p=`) {
		t.Errorf("keygen output:\n%s", out.String())
	}
	// never overwrite a key silently
	if code := dkimCommand([]string{"keygen", "-config", cfgPath, "-domain", "example.com"}, &out, &errOut); code == 0 {
		t.Error("keygen overwrote an existing key")
	}

	ks, _ := LoadDKIM(filepath.Join(dir, "dkim"))
	rec, _ := ks.Get("example.com").DNSRecord()
	for name, tc := range map[string]struct {
		txt  []string
		err  error
		code int
		want string
	}{
		// DNS providers split long records and may add spaces
		"match":   {txt: []string{strings.Replace(rec, "; p=", ";  p= ", 1)}, want: "published key matches"},
		"missing": {err: &net.DNSError{IsNotFound: true}, code: 1, want: "no TXT record published"},
		"other":   {txt: []string{"v=DKIM1; k=rsa; p=MIIBIjAN"}, code: 1, want: "does NOT match"},
		"revoked": {txt: []string{"v=DKIM1; p="}, code: 1, want: "revoked"},
	} {
		out.Reset()
		lookup := func(context.Context, string) ([]string, error) { return tc.txt, tc.err }
		code := dkimCommandWith([]string{"check", "-config", cfgPath}, &out, &errOut, lookup)
		if code != tc.code || !strings.Contains(out.String(), tc.want) {
			t.Errorf("%s: exit %d, output %q", name, code, out.String())
		}
	}
}

// End to end: an app submits to bsmtp, bsmtp signs, queues and delivers
// to an MX; the message the MX receives verifies.
func TestDKIMEndToEnd(t *testing.T) {
	keyDir := t.TempDir()
	writeKeyFile(t, keyDir, "example.com", "", true)
	signer := &dkimSigner{}
	if err := signer.reload(keyDir); err != nil {
		t.Fatal(err)
	}

	received := make(chan []byte, 1)
	d, _ := startMX(t, Config{}, func(m *Message) error { received <- m.Data; return nil }, 10, time.Second)
	qdir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: qdir}, d.Deliver)

	srv := NewServer(Config{Hostname: "bsmtp.test"}, func(m *Message) error {
		if err := signer.sign(m); err != nil {
			return err
		}
		return q.Enqueue(m.From, m.To, m.Data)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	body := testMsg[strings.Index(testMsg, "From:"):] // as the app sends it
	if err := smtp.SendMail(ln.Addr().String(), nil, "bounce@example.com", []string{"rossi@example.net"}, []byte(body)); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-received:
		vs := verify(t, signer.keys.Load(), msg)
		if len(vs) != 1 || vs[0].Err != nil {
			t.Fatalf("signature does not verify at the MX: %v\n%s", vs[0].Err, msg)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("message not delivered")
	}
}
