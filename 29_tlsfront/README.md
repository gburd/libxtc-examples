# 29_tlsfront -- a TLS front end: tenants by SNI, client certificates, resumption

`tlsfront.c` is the TLS layer of a front end that several services sit
behind: a hosting front end, an API gateway, a database proxy.  It runs
the servers and the clients that exercise them in one process, over
loopback, one scenario at a time, and checks what each side saw.

```sh
make 29_tlsfront && ./29_tlsfront      # from a libxtc build tree
make XTC_BUILD=../../build_unix test   # from this directory
```

It needs the `openssl` command to make its certificates and a libxtc
built with TLS; without either it prints `skipped` and exits 0.  The
session-resumption part needs the OpenSSL backend (the only one that
loads explicit ticket keys) and prints `resumption: skipped` elsewhere.

## Certificates are made at run time

No certificate or key is committed, not even a test one.  At start-up the
program makes a test CA, a certificate per host name it serves, an
operator's client certificate, and a second, untrusted CA with an
"intruder" certificate, in a `tlsfront.XXXXXX` directory under the
current one.  It deletes them at exit.  The serials are fixed, so the
output is the same on every run.

## What it shows

**Several tenants on one port (SNI).**  Each tenant (`alpha.test`,
`beta.test`, `admin.test`) has its own server context and certificate.
The listener's context has a callback (`xtc_tls_ctx_set_sni_cb`) that
runs after the ClientHello is parsed and before the certificate goes out;
it returns the requested tenant's context, and the handshake continues
with it.  A name no tenant serves keeps the front end's own certificate.
The client names the host with `xtc_tls_set_hostname`, which both sends
SNI and makes the client check that the certificate names that host.

The callback has a fixed signature and needs to record which tenant it
picked.  It runs on the connection proc's fiber, so it finds the
connection in the proc's dictionary (`xtc_pdict_get`), not through a
global table.

**An operators' tenant that asks for a client certificate.**
`admin.test` uses `XTC_TLS_VERIFY_REQUEST`: it asks for a certificate,
verifies one against the CA, and lets a client without one connect as
anonymous.  The reply names the caller from the verified certificate
(`xtc_tls_get_peer_subject_dn`, `_issuer_dn`, `_serial`).  A certificate
from the untrusted CA is refused, and the server logs why
(`xtc_tls_get_verify_error`).  Under TLS 1.3 the client sends its
certificate after its own side of the handshake is done, so it learns of
the refusal on its first read, not from the handshake.

**Two protocols chosen by ALPN.**  Every context offers `line/1` and
`echo/1`; the server serves the one the handshake chose
(`xtc_tls_get_alpn_selected`).

**Channel binding.**  The operator's client sends the RFC 5929
`tls-server-end-point` value (`xtc_tls_get_server_cert_hash`), and the
server compares it with its own.  They match only when both ends see the
same certificate, that is, when nothing terminated TLS in between.  This
value is the input SCRAM-SHA-256-PLUS needs.

**A handshake deadline.**  Every handshake runs under
`xtc_tls_handshake_deadline`.  A client that connects and sends nothing
holds one parked proc for two seconds and is then dropped; the rest of
the loop does not wait for it.

**An access log that has only the fd.**  The log function is handed the
connection's descriptor, as a logging layer usually is, and finds the TLS
session with `xtc_tls_by_fd`.  It prints the version, cipher and key
strength (`xtc_tls_get_cipher_bits`) to stderr, because those differ by
backend.

**Session resumption across instances, and key rotation.**  Two
front-end instances run side by side, as several processes behind one
address do.  They load the same ticket keys
(`xtc_tls_ctx_set_ticket_keys`), so a client that did a full handshake on
one resumes its session on the other.  The client saves its session after
the first read (`xtc_tls_session_get`; a TLS 1.3 ticket arrives just after
the handshake), offers it on its next connection (`xtc_tls_session_set`),
and reports whether it resumed (`xtc_tls_session_reused`).  The keys then
rotate twice, each time with the outgoing key kept for decryption, and the
client keeps resuming; when every key its ticket could be under is gone
it falls back to a full handshake.  The keys come from `/dev/urandom` and
are zeroed at exit.

**One port for plaintext and TLS.**  Instance A has a second port that
serves either, as a database or mail port does.  The server reads the
first byte itself.  `0x16` is a TLS handshake record, so the server makes
the session with `xtc_tls_create_transport` over a transport that replays
that byte before it reads the socket.  Such a session has no fd, so
`xtc_tls_handshake_deadline` cannot wait for it: the proc calls
`xtc_tls_handshake` and parks on the socket in the direction
`xtc_tls_wants_read` reports.

## Design choices

* **A proc per connection.**  Each connection's TLS waits park only its
  own fiber, so one slow client delays nobody else and the TLS code reads
  top to bottom.
* **The SNI callback swaps contexts and nothing more.**  Each tenant's
  certificate, CA and verification mode live in its own context, made at
  start-up.  The callback only chooses; it does no I/O and does not block.
* **Ticket keys on every context.**  The SNI swap moves a handshake onto
  the tenant's context, which is the one that issues and decrypts its
  ticket, so every context gets the keys.
* **What varies goes to stderr.**  Cipher names, verify texts and the
  call on which a refused client fails differ between backends and TLS
  versions.  The report on stdout records only outcomes, and `make check`
  compares it with `expected.txt`.

## Alternatives not chosen

* **A separate port per tenant.**  It needs no SNI, but every tenant
  costs a port, a firewall rule and a DNS record, and clients must know
  which port goes with which name.
* **A server-side session cache instead of tickets.**  The cache
  (`session_cache_size`) keeps the state in one process, so a client that
  lands on another instance cannot resume.  Shared ticket keys need no
  shared state between the instances.
* **STARTTLS with a negotiation round trip.**  Asking for TLS in
  plaintext first costs a round trip and is open to a downgrade by anyone
  who can strip the request.  Looking at the first byte costs nothing,
  and a client that wants TLS starts it immediately.
