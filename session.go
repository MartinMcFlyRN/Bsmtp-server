package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"time"
)

const maxLineLength = 1000 // RFC 5321 §4.5.3.1.6, including CRLF

var errLineTooLong = errors.New("line too long")

type session struct {
	srv  *Server
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer

	remoteIP string
	helo     string
	isTLS    bool

	from    string
	hasFrom bool
	to      []string
}

func newSession(s *Server, c net.Conn) *session {
	ip, _, _ := net.SplitHostPort(c.RemoteAddr().String())
	sess := &session{srv: s, conn: c, remoteIP: ip}
	sess.setConn(c)
	return sess
}

func (s *session) setConn(c net.Conn) {
	s.conn = c
	s.r = bufio.NewReaderSize(c, 4096)
	s.w = bufio.NewWriter(c)
}

func (s *session) reply(code int, format string, args ...any) {
	s.conn.SetWriteDeadline(time.Now().Add(s.srv.cfg.ReadTimeout))
	msg := fmt.Sprintf(format, args...)
	lines := strings.Split(msg, "\n")
	for i, l := range lines {
		sep := "-"
		if i == len(lines)-1 {
			sep = " "
		}
		fmt.Fprintf(s.w, "%d%s%s\r\n", code, sep, l)
	}
	s.w.Flush()
}

// readLine reads a CRLF (or LF) terminated line, without the terminator.
func (s *session) readLine() (string, error) {
	s.conn.SetReadDeadline(time.Now().Add(s.srv.cfg.ReadTimeout))
	var buf []byte
	for {
		chunk, isPrefix, err := s.r.ReadLine()
		if err != nil {
			return "", err
		}
		buf = append(buf, chunk...)
		if len(buf) > maxLineLength {
			// drain the rest of the line
			for isPrefix {
				if _, isPrefix, err = s.r.ReadLine(); err != nil {
					return "", err
				}
			}
			return "", errLineTooLong
		}
		if !isPrefix {
			return string(buf), nil
		}
	}
}

func (s *session) serve() {
	defer s.conn.Close()
	log.Printf("[%s] connected", s.remoteIP)
	defer log.Printf("[%s] disconnected", s.remoteIP)

	if !s.allowed() {
		log.Printf("[%s] rejected: not in allowed networks", s.remoteIP)
		s.reply(554, "5.7.1 Access denied")
		return
	}
	s.reply(220, "%s ESMTP %s ready", s.srv.cfg.Hostname, s.software())

	for {
		line, err := s.readLine()
		if err != nil {
			if errors.Is(err, errLineTooLong) {
				s.reply(500, "5.5.2 Line too long")
				continue
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				s.reply(421, "4.4.2 %s Timeout, closing connection", s.srv.cfg.Hostname)
			}
			return
		}

		verb, arg, _ := strings.Cut(line, " ")
		verb = strings.ToUpper(verb)
		arg = strings.TrimSpace(arg)

		switch verb {
		case "HELO":
			s.cmdHelo(arg, false)
		case "EHLO":
			s.cmdHelo(arg, true)
		case "STARTTLS":
			s.cmdStartTLS()
		case "MAIL":
			s.cmdMail(arg)
		case "RCPT":
			s.cmdRcpt(arg)
		case "DATA":
			if !s.cmdData() {
				return
			}
		case "RSET":
			s.resetTx()
			s.reply(250, "2.0.0 OK")
		case "NOOP":
			s.reply(250, "2.0.0 OK")
		case "VRFY":
			s.reply(252, "2.5.0 Cannot VRFY user, but will accept message")
		case "HELP":
			s.reply(214, "2.0.0 Commands: HELO EHLO STARTTLS MAIL RCPT DATA RSET NOOP VRFY QUIT")
		case "QUIT":
			s.reply(221, "2.0.0 %s closing connection", s.srv.cfg.Hostname)
			return
		default:
			s.reply(500, "5.5.1 Unrecognized command")
		}
	}
}

// software is the name announced to clients, with or without version.
func (s *session) software() string {
	if s.srv.cfg.ShowVersion {
		return "bsmtp " + version
	}
	return "bsmtp"
}

func (s *session) allowed() bool {
	if s.srv.cfg.AllowedNets == nil {
		return true
	}
	ip := net.ParseIP(s.remoteIP)
	for _, n := range s.srv.cfg.AllowedNets {
		if ip != nil && n.Contains(ip) {
			return true
		}
	}
	return false
}

func (s *session) resetTx() {
	s.from = ""
	s.hasFrom = false
	s.to = nil
}

func (s *session) cmdHelo(arg string, extended bool) {
	if arg == "" {
		s.reply(501, "5.5.4 Domain/address argument required")
		return
	}
	s.helo = arg
	s.resetTx()
	if !extended {
		s.reply(250, "%s Hello %s", s.srv.cfg.Hostname, arg)
		return
	}
	ext := []string{
		fmt.Sprintf("%s Hello %s", s.srv.cfg.Hostname, arg),
		"PIPELINING",
		"8BITMIME",
		"ENHANCEDSTATUSCODES",
		fmt.Sprintf("SIZE %d", s.srv.cfg.MaxMessageSize),
	}
	if s.srv.cfg.TLSConfig != nil && !s.isTLS {
		ext = append(ext, "STARTTLS")
	}
	s.reply(250, "%s", strings.Join(ext, "\n"))
}

func (s *session) cmdStartTLS() {
	if s.srv.cfg.TLSConfig == nil {
		s.reply(502, "5.5.1 STARTTLS not supported")
		return
	}
	if s.isTLS {
		s.reply(503, "5.5.1 Already running TLS")
		return
	}
	s.reply(220, "2.0.0 Ready to start TLS")
	tlsConn := tls.Server(s.conn, s.srv.cfg.TLSConfig)
	tlsConn.SetDeadline(time.Now().Add(s.srv.cfg.ReadTimeout))
	if err := tlsConn.Handshake(); err != nil {
		log.Printf("[%s] TLS handshake failed: %v", s.remoteIP, err)
		s.conn.Close()
		return
	}
	s.setConn(tlsConn)
	s.isTLS = true
	// RFC 3207: discard all prior state
	s.helo = ""
	s.resetTx()
}

// parsePath extracts the address from "FROM:<addr> PARAMS" / "TO:<addr> PARAMS".
func parsePath(arg, prefix string) (addr string, params []string, ok bool) {
	if len(arg) < len(prefix) || !strings.EqualFold(arg[:len(prefix)], prefix) {
		return "", nil, false
	}
	rest := strings.TrimSpace(arg[len(prefix):])
	if !strings.HasPrefix(rest, "<") {
		return "", nil, false
	}
	end := strings.IndexByte(rest, '>')
	if end < 0 {
		return "", nil, false
	}
	addr = rest[1:end]
	params = strings.Fields(rest[end+1:])
	return addr, params, true
}

func validAddress(a string) bool {
	at := strings.LastIndexByte(a, '@')
	return at > 0 && at < len(a)-1 && !strings.ContainsAny(a, " \t<>")
}

func (s *session) cmdMail(arg string) {
	if s.helo == "" {
		s.reply(503, "5.5.1 Send HELO/EHLO first")
		return
	}
	if s.hasFrom {
		s.reply(503, "5.5.1 Sender already specified")
		return
	}
	addr, params, ok := parsePath(arg, "FROM:")
	if !ok {
		s.reply(501, "5.5.4 Syntax: MAIL FROM:<address>")
		return
	}
	if addr != "" && !validAddress(addr) { // "<>" null sender is allowed
		s.reply(553, "5.1.7 Invalid sender address")
		return
	}
	for _, p := range params {
		k, v, _ := strings.Cut(p, "=")
		switch strings.ToUpper(k) {
		case "SIZE":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				s.reply(501, "5.5.4 Invalid SIZE parameter")
				return
			}
			if n > s.srv.cfg.MaxMessageSize {
				s.reply(552, "5.3.4 Message size exceeds limit")
				return
			}
		case "BODY":
			// 7BIT / 8BITMIME: accepted as-is
		}
	}
	s.from = addr
	s.hasFrom = true
	s.reply(250, "2.1.0 Sender OK")
}

func (s *session) cmdRcpt(arg string) {
	if !s.hasFrom {
		s.reply(503, "5.5.1 Need MAIL FROM first")
		return
	}
	addr, _, ok := parsePath(arg, "TO:")
	if !ok {
		s.reply(501, "5.5.4 Syntax: RCPT TO:<address>")
		return
	}
	if !validAddress(addr) {
		s.reply(553, "5.1.3 Invalid recipient address")
		return
	}
	if len(s.to) >= s.srv.cfg.MaxRecipients {
		s.reply(452, "4.5.3 Too many recipients")
		return
	}
	s.to = append(s.to, addr)
	s.reply(250, "2.1.5 Recipient OK")
}

// cmdData returns false if the connection should be closed.
func (s *session) cmdData() bool {
	if !s.hasFrom {
		s.reply(503, "5.5.1 Need MAIL FROM first")
		return true
	}
	if len(s.to) == 0 {
		s.reply(503, "5.5.1 Need RCPT TO first")
		return true
	}
	s.reply(354, "Start mail input; end with <CRLF>.<CRLF>")

	data, err := s.readData()
	if err != nil {
		if errors.Is(err, errTooBig) {
			s.reply(552, "5.3.4 Message size exceeds limit")
			s.resetTx()
			return true
		}
		return false
	}

	msg := &Message{
		From:     s.from,
		To:       s.to,
		Received: time.Now(),
		RemoteIP: s.remoteIP,
		Helo:     s.helo,
	}
	msg.Data = append([]byte(s.receivedHeader(msg)), data...)

	if s.srv.handler != nil {
		if err := s.srv.handler(msg); err != nil {
			log.Printf("[%s] handler error: %v", s.remoteIP, err)
			var se *SMTPError
			if errors.As(err, &se) {
				s.reply(se.Code, "%s", se.Msg)
			} else {
				s.reply(451, "4.3.0 Local error in processing")
			}
			s.resetTx()
			return true
		}
	}
	log.Printf("[%s] accepted message from <%s> to %v (%d bytes)", s.remoteIP, msg.From, msg.To, len(msg.Data))
	s.reply(250, "2.0.0 OK: message queued")
	s.resetTx()
	return true
}

var errTooBig = errors.New("message too big")

// readData reads the dot-terminated DATA body, undoing dot-stuffing.
// Lines are normalized to CRLF. On overflow it keeps reading until the
// terminator so the session stays in sync, then returns errTooBig.
func (s *session) readData() ([]byte, error) {
	var buf bytes.Buffer
	tooBig := false
	for {
		s.conn.SetReadDeadline(time.Now().Add(s.srv.cfg.ReadTimeout))
		line, err := s.r.ReadSlice('\n')
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		full := !errors.Is(err, bufio.ErrBufferFull)
		content := bytes.TrimRight(line, "\r\n")

		if full && bytes.Equal(content, []byte(".")) {
			break
		}
		if tooBig {
			continue
		}
		if len(content) > 0 && content[0] == '.' {
			content = content[1:]
		}
		buf.Write(content)
		if full {
			buf.WriteString("\r\n")
		}
		if int64(buf.Len()) > s.srv.cfg.MaxMessageSize {
			tooBig = true
			buf.Reset()
		}
	}
	if tooBig {
		return nil, errTooBig
	}
	return buf.Bytes(), nil
}

func (s *session) receivedHeader(m *Message) string {
	proto := "ESMTP"
	if s.isTLS {
		proto = "ESMTPS"
	}
	return fmt.Sprintf("Received: from %s ([%s])\r\n\tby %s (%s) with %s;\r\n\t%s\r\n",
		s.helo, s.remoteIP, s.srv.cfg.Hostname, s.software(), proto,
		m.Received.Format(time.RFC1123Z))
}
