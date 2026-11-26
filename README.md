# bsmtp

bsmtp is a small outbound SMTP server written in Go, built for sending DEM
(direct email marketing) campaigns. Your application submits messages to it
over SMTP. bsmtp stores them in a queue on disk and delivers them to each
recipient's mail server while respecting the hourly sending limits you set.

```
your app ──SMTP──▶ bsmtp ──▶ disk queue ──▶ rate limiter ──▶ recipient MX
                                 ▲                               │
                                 └──── retry on 4xx ◀────────────┘
```

## Features

- **SMTP submission server** (RFC 5321): EHLO/HELO, MAIL, RCPT, DATA, RSET,
  NOOP, VRFY, QUIT, with PIPELINING, 8BITMIME, SIZE, ENHANCEDSTATUSCODES and
  optional STARTTLS.
- **Persistent queue**: each message is stored once on disk, with one queue
  item per recipient. Pending mail survives restarts.
- **Rate limiting**:
  - a global limit of emails per hour;
  - a default limit per destination domain;
  - per-domain overrides (for example `gmail.com = 1000`).

  Sends are spread evenly across the hour rather than sent in bursts.
- **Retries**:
  - temporary failures (4xx replies, network errors) are retried with
    exponential backoff, up to `max_retries` times;
  - permanent failures (5xx replies) bounce immediately.
- **Direct MX delivery**: MX hosts are tried in preference order, falling back
  to the domain's address records when it has no MX. Null MX (RFC 7505) is
  handled. Opportunistic STARTTLS is used when the remote server offers it.
- **Delivery log**: every attempt is recorded in `queue/delivery.log` as JSON
  lines, which you can use for bounce processing and reporting.
- **Access control**: only allowlisted networks may submit mail (localhost by
  default), so the server is not an open relay.
- **Single config file** in TOML, validated at startup.

## Requirements

- Go 1.27 or later
- To deliver mail in production you also need:
  - outbound access to port 25;
  - a reverse DNS (PTR) record for your sending IP that matches `hostname`.

## Build and run

```sh
go build -o bsmtp .
./bsmtp                         # reads ./bsmtp.toml
./bsmtp -config /etc/bsmtp.toml # explicit config path
./bsmtp -version
```

To set the version at build time:

```sh
go build -ldflags "-X main.version=1.0.0" -o bsmtp .
```

- If `bsmtp.toml` is missing from the current directory, bsmtp starts with
  the built-in defaults and logs it.
- If a path given with `-config` does not exist, bsmtp exits with an error.

Stop the server with `Ctrl+C` or `SIGTERM`. It stops accepting connections and
waits for in-flight deliveries to finish, for up to 30 seconds.

## Configuration

[`bsmtp.toml`](bsmtp.toml) contains every setting at its default value.
[`bsmtp.example.toml`](bsmtp.example.toml) contains suggested values for a DEM
setup. Keys you leave out keep their defaults. An unknown key or an invalid
value stops the server at startup with an explanatory message.

### `[server]`: incoming SMTP

| Key | Default | Description |
|---|---|---|
| `listen` | `":2525"` | Listen address |
| `hostname` | machine hostname | Name used in the banner and in outgoing EHLO. Set it to your PTR name |
| `allow` | `["127.0.0.0/8", "::1/128"]` | Networks (CIDR or IP) allowed to submit mail. `["any"]` allows everyone and makes the server an **open relay** |
| `show_version` | `true` | Show the bsmtp version in the banner and the `Received:` header |
| `max_message_size` | `26214400` | Maximum message size in bytes |
| `max_recipients` | `100` | Maximum recipients per message |
| `read_timeout` | `"5m"` | Idle timeout per command |
| `tls_cert`, `tls_key` | empty | PEM files. When both are set, STARTTLS is offered to clients |

### `[queue]`: queue and retries

| Key | Default | Description |
|---|---|---|
| `dir` | `"queue"` | Queue directory |
| `workers` | `10` | Concurrent outgoing connections |
| `max_retries` | `5` | Retries after the first attempt on temporary failures |
| `retry_delay` | `"10m"` | Delay before the first retry. Doubles at each retry |
| `max_retry_delay` | `"4h"` | Upper limit for the retry delay |

With the defaults, a message that keeps receiving 4xx replies is retried after
10m, 20m, 40m, 80m and 160m. After that it bounces.

### `[rate]`: sending limits

| Key | Default | Description |
|---|---|---|
| `global` | `0` | Maximum emails per hour in total. `0` means unlimited |
| `domain` | `0` | Default maximum emails per hour per destination domain. `0` means unlimited |
| `[rate.domains]` | empty | Per-domain overrides, for example `"gmail.com" = 1000` |

How the limits are applied:

- Each limit spaces sends evenly. For example, `1000` per hour means one email
  every 3.6 seconds.
- An email is sent only when both the global limit and its domain's limit allow
  it.
- Domains take turns, so a list made mostly of one provider does not delay the
  others.
- Retries count against the limits, because the receiving server sees them as
  new connections.

### `[delivery]`: outgoing SMTP

| Key | Default | Description |
|---|---|---|
| `port` | `25` | Destination port. Change it only for testing |
| `dial_timeout` | `"30s"` | Connection timeout |
| `timeout` | `"5m"` | Maximum duration of one SMTP session with a remote MX |

## Queue layout

```
queue/
├── msgs/<id>.eml     message data, stored once per message
├── items/<id>.json   one file per recipient: envelope, attempts, next retry
└── delivery.log      outcome of every attempt (JSON lines)
```

Files are written atomically (write to a temporary file, then rename). When
all recipients of a message are done, the message file is removed.

Example lines from `delivery.log`:

```json
{"time":"2026-11-26T10:31:02+01:00","status":"deferred","id":"…","from":"news@example.it","to":"mario@gmail.com","attempts":1,"code":451,"mx":"gmail-smtp-in.l.google.com","error":"… 4.7.1 Greylisted, try later"}
{"time":"2026-11-26T10:41:05+01:00","status":"sent","id":"…","from":"news@example.it","to":"mario@gmail.com","attempts":2}
{"time":"2026-11-26T10:31:03+01:00","status":"bounced","id":"…","from":"news@example.it","to":"nobody@libero.it","attempts":1,"code":550,"mx":"…","error":"… 5.1.1 User unknown"}
```

The `status` field takes one of three values:

| Status | Meaning |
|---|---|
| `sent` | Accepted by the recipient's MX |
| `deferred` | Temporary failure, will be retried |
| `bounced` | Permanent failure or retries exhausted. Remove the address from your list |

## Sending a test message

With bsmtp running locally:

```sh
printf 'EHLO test\r\nMAIL FROM:<news@example.it>\r\nRCPT TO:<you@example.com>\r\nDATA\r\nSubject: Test\r\n\r\nHello!\r\n.\r\nQUIT\r\n' \
  | nc 127.0.0.1 2525
```

Any SMTP client library works too. Point it at `127.0.0.1:2525` without
authentication.

## Project structure

| File | Contents |
|---|---|
| [`main.go`](main.go) | Entry point: flags, startup and graceful shutdown |
| [`config.go`](config.go) | TOML config, defaults, validation, version |
| [`server.go`](server.go) | SMTP listener and connection management |
| [`session.go`](session.go) | SMTP protocol handling for each connection |
| [`queue.go`](queue.go) | Persistent queue, dispatcher, retries, delivery log |
| [`limiter.go`](limiter.go) | Hourly rate limiter |
| [`delivery.go`](delivery.go) | MX lookup and delivery to remote servers |
| `*_test.go` | Tests |

## Tests

```sh
go test -race ./...
```

The tests cover:

- the SMTP protocol;
- rate limits;
- retry and bounce logic;
- restoring the queue after a restart;
- end-to-end delivery against a local bsmtp instance acting as the remote MX,
  which returns greylisting and "user unknown" replies;
- configuration parsing.

## Limitations and known behavior

- **No DKIM signing yet.** Major providers send unsigned bulk mail to spam.
  Configure SPF, DKIM and DMARC before sending campaigns.
- **No SMTP AUTH.** Access is controlled only by the IP allowlist.
- **No per-domain pause on throttling.** Each item is retried on its own, even
  when a provider is temporarily rate-limiting you (for example Gmail
  `421 4.7.28`).
- **Possible duplicates after a crash.** If the process dies during a delivery,
  that item is retried on restart and the recipient may receive it twice.
- **One recipient per SMTP transaction** when delivering. This suits
  personalized DEM messages.
- **Outbound TLS does not verify certificates.** It encrypts when the remote
  server offers STARTTLS, but does not check the certificate (MTA-STS and DANE
  are not implemented).
