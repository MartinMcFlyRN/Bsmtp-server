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
- **Split persistent queue** built for large volumes:
  - mail is stored on disk by state (`incoming`, `active`, `deferred`);
  - only a bounded number of entries is kept in memory;
  - pending mail survives restarts, and a restart reads file names only, not
    file contents.

  See [Queue design](#queue-design).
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
- **Connection reuse and per-domain limits**:
  - each connection carries several emails;
  - a maximum number of simultaneous connections applies to each domain;
  - a domain that replies `421` or cannot be reached is paused.

  See [Connections and throttling](#connections-and-throttling).
- **DKIM signing per domain**: one file per sending domain in `dkim/`, with
  RSA or Ed25519 keys, a key generator and a DNS check. See
  [DKIM signing](#dkim-signing).
- **Queue management command**: `bsmtp queue stats | flush | remove` works
  while the server is running. See [Managing the queue](#managing-the-queue).
- **Group fsync**: emails accepted at the same time share one disk flush.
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
./bsmtp queue stats             # see "Managing the queue"
./bsmtp dkim keygen -domain example.com  # see "DKIM signing"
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
| `active_limit` | `10000` | Maximum entries held in memory. The rest waits on disk |
| `fsync` | `true` | Flush each accepted email to disk before replying `250`. Emails accepted at the same time share one flush (see [Group fsync](#group-fsync)). `false` is much faster but can lose recent mail on a power loss |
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
- A rate-limited domain keeps at most 5 minutes' worth of sends in memory. The
  rest of its backlog is parked in `deferred/`, each email at the time it will
  be sent. For example, a list of 500,000 Gmail addresses at 1000/h neither
  fills memory nor delays other domains.

### `[delivery]`: outgoing SMTP

| Key | Default | Description |
|---|---|---|
| `port` | `25` | Destination port. Change it only for testing |
| `dial_timeout` | `"30s"` | Connection timeout |
| `timeout` | `"5m"` | Maximum duration of one SMTP transaction with a remote MX |
| `max_connections` | `2` | Maximum simultaneous connections to each destination domain. `0` means unlimited |
| `[delivery.connections]` | empty | Per-domain overrides, for example `"gmail.com" = 5` |
| `max_messages_per_connection` | `50` | Emails sent over one connection before `QUIT`. `1` opens a new connection for every email |
| `idle_timeout` | `"15s"` | Close a connection unused for this long. `"0s"` disables reuse |
| `throttle_pause` | `"5m"` | Pause the whole domain after a `421` reply or when none of its MX hosts is reachable. `"0s"` disables pausing |

### `[dkim]`: signing

| Key | Default | Description |
|---|---|---|
| `dir` | `"dkim"` | Directory with one `<domain>.toml` file per signing domain. `""` disables signing |
| `require` | `false` | `true` rejects (`550 5.7.1`) messages whose `From:` domain has no key. `false` sends them unsigned and logs the domain once |

## DKIM signing

Every message is signed when bsmtp accepts it, once, before it is split into
per-recipient queue entries. Signing therefore costs one RSA operation per
submitted message (about 1 ms for a 2048-bit key), not one per delivery
attempt.

### Which key signs a message

bsmtp takes the domain of the `From:` header, the address DMARC aligns with,
and looks for `dkim/<domain>.toml`. If there is no such file, it tries the
parent domains whose file sets `subdomains = true`. For example,
`news.example.com` is signed with `d=example.com`, which DMARC relaxed
alignment accepts. If the message has no `From:` header, the envelope sender's
domain is used.

### Creating a key

```sh
./bsmtp dkim keygen -domain example.com                  # RSA 2048, selector bsmtpYYYYMM
./bsmtp dkim keygen -domain example.com -type ed25519 -selector ed1
```

This writes `dkim/example.com.toml` with permissions `600` and prints the TXT
record to publish:

```
bsmtp202611._domainkey.example.com. IN TXT ( "v=DKIM1; k=rsa; p=MIIBIjAN..." "...IDAQAB" )
```

Then:

1. Publish the record with your DNS provider.
2. Run `./bsmtp dkim check` to confirm the published key matches the private
   key.
3. Make a running server load the new file with `kill -HUP <pid>`. There is no
   need to restart, and if a file has errors the server keeps the previous
   keys.

`./bsmtp dkim dns [-domain D]` prints the records again at any time.

### The domain file

`dkim/<domain>.toml`. The file name is the signing domain (`d=`):

| Key | Default | Description |
|---|---|---|
| `selector` | required | DNS label of the key (`<selector>._domainkey.<domain>`) |
| `private_key` | | PEM private key, inline (PKCS#8 or PKCS#1, RSA or Ed25519) |
| `private_key_file` | | Path to a PEM file instead, relative to the `dkim` directory |
| `canonicalization` | `"relaxed/relaxed"` | `header/body`, each `relaxed` or `simple` |
| `headers` | see below | Header fields signed when present. Must include `From` |
| `oversign` | see below | Header fields signed one extra time, so a copy added later (a second `From:` or `Subject:`) breaks the signature |
| `expiration` | `"0s"` | Signature validity (`x=` tag). `0s` means it never expires. If you set it, make it longer than the queue's retry window |
| `identity` | none | `i=` tag, an address in the domain or a subdomain |
| `subdomains` | `false` | Also sign mail from subdomains of this domain |

Signed by default: `From`, `Reply-To`, `Subject`, `Date`, `To`, `Cc`,
`Message-ID`, `In-Reply-To`, `References`, `MIME-Version`, `Content-Type`,
`Content-Transfer-Encoding`, `Content-Disposition`, `List-Id`,
`List-Unsubscribe`, `List-Unsubscribe-Post` and `Feedback-ID`.

Oversigned by default: `From`, `Reply-To`, `Subject`, `Date`, `To`, `Cc`,
`List-Unsubscribe` and `List-Unsubscribe-Post`.

Gmail and Yahoo require `List-Unsubscribe` and `List-Unsubscribe-Post` to be
covered by the DKIM signature for one-click unsubscribe in bulk mail. The
`Received` header that bsmtp adds is never signed.

### Key rotation

1. Generate a key with a new selector into a temporary directory, or edit the
   file's `selector` and `private_key` by hand.
2. Publish the new record and wait for DNS to propagate.
3. Switch the file to the new key and run `kill -HUP <pid>`.
4. Remove the old record a few days later, once queued mail signed with it has
   been delivered.

## Connections and throttling

For deliverability, what counts most is how many connections you open to a
provider at the same time. Too many parallel connections from one IP get
throttled (`421 … too many connections`), slowed down or blocked. Reusing
connections saves the TCP, TLS and EHLO handshakes on every email, often a few
hundred milliseconds each.

### Connection reuse

- After a delivery, the connection stays open for the same destination domain.
- The next email to that domain sends `RSET` and then its transaction.
- If the server has dropped the connection in the meantime, a new one is opened
  transparently. This does not count as a failed attempt.
- A connection is closed with `QUIT` in any of these cases:
  - it has sent `max_messages_per_connection` emails;
  - it has been unused for `idle_timeout`;
  - the server replies `421`;
  - a network error occurs.
- A rejected email (for example `550 user unknown`) does not close the
  connection.

### Connection limit per domain

- bsmtp never runs more than `max_connections` deliveries to one domain at the
  same time.
- Each delivery uses one connection, so that is also the number of open
  connections.
- Other domains are not affected: their deliveries continue in parallel, up to
  `queue.workers` in total.

A domain limited only by connections, with no hourly rate, still cannot fill
the active queue:

- bsmtp measures the domain's average delivery time to estimate its throughput.
- It keeps about 5 minutes' worth of sends in memory and parks the rest in
  `deferred/`.
- Until the first deliveries are measured, it keeps a small batch in memory and
  checks the rest again after a few seconds.

### Throttling pause

When a delivery gets a `421` reply, or none of the domain's MX hosts can be
reached (connection refused, timeout, DNS failure):

- The whole domain is paused for `throttle_pause`.
- Only the email that received the error counts as a retry attempt.
- The other emails for that domain wait without using up attempts.
- Other domains keep sending.

`bsmtp queue stats` lists the paused domains. `bsmtp queue flush -domain <d>`
resumes one immediately.

### Suggested starting values

| Setting | Suggested value |
|---|---|
| `max_connections` | `2` by default, a few more (3–5) for the big providers that accept them, and `1` for strict providers |
| `max_messages_per_connection` | `20`–`100` |
| `idle_timeout` | `10s`–`30s` |

Watch `delivery.log` for `421` replies and lower the limits for domains that
send them.

## Queue design

The queue is split by state into directories, in the style of Postfix:

```
queue/
├── incoming/<hh>/<id>.<n>   accepted, not yet scheduled
├── active/<hh>/<id>.<n>     in memory: waiting for a send slot or being delivered
├── deferred/<ms>/<id>.<n>   waiting for a retry or for a rate-limited domain
├── corrupt/                 unreadable entries, set aside for inspection
├── delivery.log             outcome of every attempt (JSON lines)
├── control.sock             admin socket of the running server (owner only)
└── .lock                    held by the process using the queue
```

**Entries**

- Each entry is **one file per recipient**: a JSON header line (`from`, `to`,
  `created`) followed by the raw message.
- A file is written once and never modified. Moving it between states is a
  `rename`, which is cheap and atomic.
- The file name records the attempts made so far in `<n>`. A deferred file's
  due time is the name of its directory, so updating either needs no rewrite.

**Directories**

- `<hh>` is one of 256 hash buckets, so even with millions of entries each
  directory stays small.
- `<ms>` is a time bucket: the due time in Unix milliseconds, rounded up to the
  minute. Finding due work only lists the bucket names, never the files inside
  waiting buckets.

**Flow**

```
Enqueue ─▶ incoming ─▶ (loader) ─▶ active ─▶ dispatcher ─▶ deliver
                          ▲           │                      │
                          │           └─ domain over its     ├─ sent / bounced ─▶ file removed
                          │              share ─▶ deferred   └─ 4xx ─▶ deferred/<retry time>
                          └──── due buckets ◀──── deferred
```

1. **Enqueue**
   - SMTP submission writes the entries under temporary names, then renames
     them into `incoming/`.
   - If any write fails, no recipient becomes visible and the client receives
     `451`.
2. **Loader**
   - Keeps the active queue filled up to `active_limit`, taking due
     `deferred/` buckets first and then `incoming/`.
   - When a rate-limited domain already holds its share, the loader parks the
     entry in the deferred bucket of its future send slot.
3. **Dispatcher**
   - Picks the next domain allowed to send, according to the global and
     per-domain limits.
   - Rotates between domains that are ready at the same time.
4. **Single owner**
   - The process using the queue holds an exclusive lock on `queue/.lock`.
   - A second server on the same directory refuses to start.
5. **Crash recovery**
   - On startup, entries left in `active/` are moved back to `incoming/`.
   - Interrupted writes, which are dot-prefixed temporary files, are removed.

### Group fsync

With `fsync = true`, bsmtp replies `250` only once the email is on stable
storage. Each email is written under a temporary name, synced to disk, renamed
into `incoming/`, and then its directory entry is synced too, so an email that
was accepted cannot be lost.

Emails submitted at the same moment by different SMTP sessions are committed
together, with two disk barriers per group instead of two per email. The busier
the server, the bigger the groups:

| Parallel SMTP sessions | Accepted/s with fsync (macOS) | Emails per disk flush |
|---|---|---|
| 1 | ~140 | 1 |
| 20 | ~1,450 | 10 |
| 100 | ~3,200 | 50 |

Submit over several SMTP connections in parallel (for example 20 to 100) to
benefit from this.

The disk barriers depend on the system:

| System | Barrier used |
|---|---|
| Linux | One `syncfs` per barrier. The queue directory must be on a single filesystem |
| macOS | A plain `fsync` per file, plus one `F_FULLFSYNC` per barrier to flush the drive cache |
| Other systems | One sync per file and per directory |

### Performance

Measured on a MacBook with 20 KB messages:

| Operation | Result |
|---|---|
| Enqueue with `fsync = false`, 20 sessions | ~10,000/s |
| Enqueue with `fsync = true`, 100 sessions | ~3,200/s |
| Restart with 200,000 pending | 0.09 s |
| Dispatch throughput, instant delivery | ~4,700/s |

Real delivery, at tens to hundreds of emails per second, is far below these
figures.

## Managing the queue

```sh
bsmtp queue stats                         # emails per state
bsmtp queue stats -domains -top 20        # plus the 20 largest destination domains
bsmtp queue flush                         # retry all deferred emails now
bsmtp queue flush -domain gmail.com       # only those for one domain
bsmtp queue remove -from promo@example.it # stop a campaign (by envelope sender)
bsmtp queue remove -domain example.com    # or by -to <address>, or -all
```

Every command accepts `-config <file>` and uses the queue directory from it.

**Running server or not**

- If the server is running, the command is executed by it through
  `queue/control.sock`, so its in-memory state stays consistent.
- If the server is stopped, the command opens the queue directly.
- A line on stderr says which of the two happened.

**What each command does**

- **`stats`**
  - Shows the counts kept by the server, which is instant.
  - `-domains` reads the header of every email on disk, so it is slower on very
    large queues.
- **`flush`**
  - Makes matching deferred emails due now.
  - Rate limits still apply. Emails parked for a rate-limited domain are parked
    again, in order.
- **`remove`**
  - Deletes matching emails from `incoming/`, `deferred/` and the active queue
    in memory, so a campaign stops immediately.
  - Emails being delivered at that moment are not interrupted. The command
    reports how many there are.
  - Each removed email gets a `removed` line in `delivery.log`.
  - It requires a filter or `-all`.
- **Filters** (`-from`, `-to`, `-domain`) are exact and case-insensitive. When
  combined, all of them must match.

While `flush` or `remove` run, the server pauses refilling the active queue.
On a queue of millions of emails, this can briefly slow sending down.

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
| `removed` | Deleted with `bsmtp queue remove` |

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
| [`queue.go`](queue.go) | Split queue: storage, loader, dispatcher, retries, delivery log |
| [`queue_admin.go`](queue_admin.go) | Queue stats, flush, remove, control socket |
| [`queue_cmd.go`](queue_cmd.go) | `bsmtp queue` command line |
| [`commit.go`](commit.go) | Group fsync |
| `sync_*.go`, `lock_*.go` | Platform-specific disk sync and directory lock |
| [`limiter.go`](limiter.go) | Hourly rate limiter |
| [`dkim.go`](dkim.go) | DKIM key files, signing, reload |
| [`dkim_cmd.go`](dkim_cmd.go) | `bsmtp dkim keygen \| dns \| check` |
| [`delivery.go`](delivery.go) | MX lookup, delivery, connection reuse, error classification |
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
- DKIM signing and verification (RSA and Ed25519, tampering, key lookup,
  bad key files, key generation, DNS check), including a signature verified
  after the message travelled through the queue to an MX;
- configuration parsing.

## Limitations and known behavior

- **One DKIM signature per message.** Dual signing (RSA and Ed25519 together)
  is not supported. Use RSA 2048, which every receiver verifies. SPF and DMARC
  are DNS records you must publish yourself.
- **Messages are signed when accepted.** Changing a key does not re-sign mail
  already in the queue, so keep old DNS records published until the queue has
  drained.
- **No SMTP AUTH.** Access is controlled only by the IP allowlist.
- **Only `421` replies and unreachable MX hosts pause a domain.** Some
  providers signal throttling with other `4xx` codes (for example `451 4.7.x`).
  Those count as normal temporary failures.
- **Connections are not shared between domains.** Two domains hosted on the
  same MX (for example several Google Workspace domains) each open their own
  connections.
- **Possible duplicates after a crash.** If the process dies during a delivery,
  that item is retried on restart and the recipient may receive it twice.
- **One recipient per SMTP transaction** when delivering. This suits
  personalized DEM messages.
- **Multi-recipient messages are stored once per recipient.** A message
  submitted with 100 recipients is written 100 times. DEM messages usually have
  one recipient each, so this rarely matters.
- **Old queue format is not migrated.** If `queue/items/` and `queue/msgs/`
  from version 0.2 exist, they are ignored with a warning.
- **Outbound TLS does not verify certificates.** It encrypts when the remote
  server offers STARTTLS, but does not check the certificate (MTA-STS and DANE
  are not implemented).
