/*-
 * Copyright (c) 2026, The XTC Project
 * Use of this source code is governed by the ISC License.
 *
 * examples/29_tlsfront/tlsfront.c -- a TLS front end for several tenants
 * on one port.
 *
 * One listener serves several host names, each with its own certificate,
 * the way a hosting front end or an API gateway does: the server reads
 * the name the client asked for (SNI) from the ClientHello and swaps in
 * that tenant's context (xtc_tls_ctx_set_sni_cb) before the certificate
 * goes out.  A client that names no known tenant gets the front end's
 * own certificate.
 *
 * One tenant, admin.test, is for operators: its context asks for a
 * client certificate (XTC_TLS_VERIFY_REQUEST).  A client that presents
 * one signed by the operators' CA is identified by its certificate
 * (subject, issuer, serial); a client that presents none still connects
 * and is treated as anonymous; a client whose certificate the CA did not
 * sign is refused during the handshake.
 *
 * Every tenant speaks two protocols, chosen by ALPN in the handshake:
 * "line/1" (a request line, a reply line) and "echo/1".  An operator's
 * client also checks channel binding: both ends hash the server's
 * certificate (RFC 5929 tls-server-end-point, the input SCRAM-PLUS
 * uses) and the server compares the client's value with its own, which
 * proves no interceptor terminated TLS in between.
 *
 * A client that connects and never finishes its handshake (a port scan,
 * a slowloris) costs one parked proc until the handshake deadline, then
 * is dropped; nothing else on the loop waits for it.
 *
 * Two front-end instances run side by side on separate ports, the way
 * several server processes sit behind one load-balanced address.  They
 * share their session-ticket keys, so a client that did a full handshake
 * with one resumes its session on the other (an abbreviated handshake,
 * no certificate exchange).  Then the keys rotate: the outgoing key
 * still decrypts tickets issued under it, until the next rotation drops
 * it and those clients fall back to a full handshake.
 *
 * Instance A also has a second port that speaks plaintext OR TLS, the
 * way a database or mail server's single port does (STARTTLS-style
 * negotiation without a negotiation round trip).  The server reads the
 * first bytes itself and, when they are a TLS handshake record, hands
 * them to the TLS layer through a custom transport
 * (xtc_tls_create_transport) that replays them before reading the
 * socket; anything else is served as plaintext.  Each connection is an xtc_proc; every TLS wait parks
 * that proc's fiber, so the loop keeps serving the other connections.
 *
 * Certificates: never commit one, not even a test key.  The program makes
 * a throwaway CA and the certificates it signs with the openssl CLI at
 * start-up, in a directory under the current one, and deletes them at
 * exit.  Without the openssl CLI, or in a libxtc built without TLS, it
 * says "skipped" and exits 0.
 *
 * Output is deterministic: the scenarios run one after another from one
 * driver proc and print what the client and the server saw.  The access
 * log (version and cipher, which differ by TLS backend) goes to stderr.
 * Exit 0 iff every check holds.
 *
 * Uses only the public xtc_* API (this is a consumer program).
 */

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L /* mkdtemp */
#endif
#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE 1 /* macOS: mkdtemp under _POSIX_C_SOURCE */
#endif

#include <errno.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <netinet/in.h>

#include "xtc.h"

#define MS (1000LL * 1000)
#define HANDSHAKE_NS (2000 * MS) /* a client gets 2 s to finish TLS */
#define IO_NS (2000 * MS)        /* and 2 s per read or write after it */
#define PATH_CAP 512

/* The certificates the program makes, by file stem.  "front" is the
 * front end's own (the default); the tenants each have one. */
enum { CERT_FRONT, CERT_ALPHA, CERT_BETA, CERT_ADMIN, CERT_OPERATOR,
	N_CERT };

static const char *const cert_cn[N_CERT] = { "front.test", "alpha.test",
	"beta.test", "admin.test", "operator.ops" };

/* The protocols every context offers, server preference first, in ALPN
 * wire form (a length byte before each name). */
#define ALPN_PROTOS "\x06" "line/1" "\x06" "echo/1"

/* A tenant: the host name it serves, its context, and its traffic. */
struct tenant {
	const char *host;
	xtc_tls_ctx_t *ctx;
	int conns; /* handshakes that selected it */
};

#define N_TENANT 3
#define T_ADMIN 2 /* tenants[T_ADMIN] asks for a client certificate */

/* The front end: the default context, the tenants, the listener. */
struct front {
	const char *name; /* "A" or "B", for the report */
	xtc_tls_ctx_t *dflt;
	struct tenant tenants[N_TENANT];
	xtc_loop_t *loop; /* the conn procs run here */
	int listen_fd;
	int port;
	int mixed_fd;   /* plaintext-or-TLS port, or -1 */
	int mixed_port;
	int dflt_conns; /* handshakes that kept the default */
	int dropped;    /* handshakes past their deadline */
};

/* One accepted connection, owned by its conn proc. */
struct conn {
	struct front *f;
	int fd;
	struct tenant *tenant; /* set by the SNI callback; NULL = default */
};

static char dir[64]; /* "tlsfront.XXXXXX", relative to the cwd */
static int failures;

static void
check(int ok, const char *what)
{
	if (!ok) {
		printf("CHECK FAILED: %s\n", what);
		failures++;
	}
}

/* ---- certificates (made at run time, never committed) ------------- */

/* Run a shell command built from fmt; 0 iff it exited 0. */
static int
sh(const char *fmt, ...)
{
	char cmd[4096];
	va_list ap;
	int n;

	va_start(ap, fmt);
	n = vsnprintf(cmd, sizeof cmd, fmt, ap);
	va_end(ap);
	if (n < 0 || (size_t)n >= sizeof cmd)
		return -1;
	return system(cmd) == 0 ? 0 : -1;
}

/* The path of `stem` + `suffix` in the certificate directory. */
static const char *
path(char *buf, const char *stem, const char *suffix)
{
	(void)snprintf(buf, PATH_CAP, "%s/%s%s", dir, stem, suffix);
	return buf;
}

/*
 * A certificate for `cn` (also its subjectAltName), signed by the CA
 * `ca_stem`, with a fixed serial so the output does not change between runs.
 */
static int
make_leaf(const char *cn, const char *ca_stem, int serial)
{
	char ext[PATH_CAP], key[PATH_CAP], csr[PATH_CAP], pem[PATH_CAP];
	char ca[PATH_CAP], cakey[PATH_CAP];
	FILE *f;

	if ((f = fopen(path(ext, cn, ".ext"), "w")) == NULL)
		return -1;
	fprintf(f, "basicConstraints = CA:FALSE\nsubjectAltName = DNS:%s\n",
	    cn);
	fclose(f);
	return sh("openssl req -new -newkey rsa:2048 -nodes -subj "
		  "/CN=%s/O=tlsfront -keyout %s -out %s >/dev/null 2>&1 && "
		  "openssl x509 -req -in %s -CA %s -CAkey %s -set_serial %d "
		  "-days 1 -extfile %s -out %s >/dev/null 2>&1",
	    cn, path(key, cn, ".key"), path(csr, cn, ".csr"), csr,
	    path(ca, ca_stem, ".pem"), path(cakey, ca_stem, ".key"), serial,
	    ext,
	    path(pem, cn, ".pem"));
}

/* The test CA, then every certificate it signs. */
static int
make_certs(void)
{
	char key[PATH_CAP], pem[PATH_CAP];
	int i;

	if (sh("openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "
	       "/CN=tlsfront-test-ca -addext basicConstraints=critical,CA:TRUE "
	       "-keyout %s -out %s >/dev/null 2>&1",
		path(key, "ca", ".key"), path(pem, "ca", ".pem")) != 0)
		return -1;
	for (i = 0; i < N_CERT; i++)
		if (make_leaf(cert_cn[i], "ca", 1001 + i) != 0)
			return -1;
	/* A second CA nobody trusts, and a client certificate from it. */
	if (sh("openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "
	       "/CN=rogue-ca -addext basicConstraints=critical,CA:TRUE "
	       "-keyout %s -out %s >/dev/null 2>&1",
		path(key, "rogue", ".key"), path(pem, "rogue", ".pem")) != 0)
		return -1;
	return make_leaf("intruder.ops", "rogue", 666);
}

/* Remove every file make_certs may have made, then the directory. */
static void
remove_certs(void)
{
	static const char *const sfx[] = { ".key", ".pem", ".csr", ".ext",
		".srl" };
	char p[PATH_CAP];
	size_t s;
	int i;

	for (s = 0; s < sizeof sfx / sizeof sfx[0]; s++) {
		(void)unlink(path(p, "ca", sfx[s]));
		(void)unlink(path(p, "rogue", sfx[s]));
		(void)unlink(path(p, "intruder.ops", sfx[s]));
		for (i = 0; i < N_CERT; i++)
			(void)unlink(path(p, cert_cn[i], sfx[s]));
	}
	(void)rmdir(dir);
}

/* ---- TLS I/O on a fiber ------------------------------------------ */

/* One TLS read or write returned XTC_E_AGAIN: park until the socket is
 * ready in the direction TLS asked for.  Any other rc is final. */
static int
tls_wait(xtc_tls_t *tls, int fd, int rc)
{
	uint32_t rev;

	if (rc != XTC_E_AGAIN)
		return rc;
	return xtc_proc_wait_fd(fd,
	    xtc_tls_wants_write(tls) ? XTC_IO_WRITABLE : XTC_IO_READABLE,
	    IO_NS, &rev);
}

static int
tls_write_all(xtc_tls_t *tls, int fd, const char *p)
{
	size_t len = strlen(p), n;
	int rc;

	while (len > 0) {
		rc = xtc_tls_write(tls, p, len, &n);
		if (rc == XTC_OK) {
			p += n;
			len -= n;
		} else if ((rc = tls_wait(tls, fd, rc)) != XTC_OK) {
			return rc;
		}
	}
	return XTC_OK;
}

/* Read one line (at most cap - 1 bytes, NUL-terminated, newline kept). */
static int
tls_read_line(xtc_tls_t *tls, int fd, char *buf, size_t cap)
{
	size_t got = 0, n;
	int rc;

	while ((got == 0 || buf[got - 1] != '\n') && got < cap - 1) {
		rc = xtc_tls_read(tls, buf + got, cap - 1 - got, &n);
		if (rc == XTC_OK && n == 0)
			return XTC_E_IO; /* the peer closed first */
		if (rc == XTC_OK)
			got += n;
		else if ((rc = tls_wait(tls, fd, rc)) != XTC_OK)
			return rc;
	}
	buf[got] = '\0';
	return XTC_OK;
}

/* ---- the server --------------------------------------------------- */

/*
 * The SNI callback: runs inside the conn proc's handshake, after the
 * ClientHello is parsed and before the certificate is chosen.  It
 * returns the requested tenant's context, or NULL to keep the default.
 * It runs on the conn proc's own fiber, so the proc's dictionary holds
 * the connection it is choosing for.
 */
static xtc_tls_ctx_t *
pick_tenant(xtc_tls_t *tls, const char *host, void *ud)
{
	struct front *f = ud;
	struct conn *c = NULL;
	void *v = NULL;
	int i;

	(void)tls;
	if (xtc_pdict_get("conn", &v) == XTC_OK)
		c = v;
	for (i = 0; host != NULL && i < N_TENANT; i++) {
		if (strcmp(host, f->tenants[i].host) == 0) {
			if (c != NULL)
				c->tenant = &f->tenants[i];
			return f->tenants[i].ctx;
		}
	}
	return NULL;
}

/*
 * Who is calling: on the admin tenant, the verified client certificate's
 * subject, issuer and serial, or "anonymous" when the client sent none.
 * Elsewhere no certificate is asked for, so there is nobody to name.
 */
static void
identify(xtc_tls_t *tls, const struct conn *c, char *buf, size_t cap)
{
	char subj[256], iss[256], serial[64];

	if (c->tenant == NULL || c->tenant != &c->f->tenants[T_ADMIN]) {
		(void)snprintf(buf, cap, "-");
		return;
	}
	if (!xtc_tls_has_peer_cert(tls) ||
	    xtc_tls_get_peer_subject_dn(tls, subj, sizeof subj) != XTC_OK ||
	    xtc_tls_get_peer_issuer_dn(tls, iss, sizeof iss) != XTC_OK ||
	    xtc_tls_get_peer_serial(tls, serial, sizeof serial) != XTC_OK) {
		(void)snprintf(buf, cap, "anonymous");
		return;
	}
	(void)snprintf(buf, cap, "%s (issuer %s, serial %s)", subj, iss,
	    serial);
}

/*
 * The access log.  It is handed only the connection's fd, the way a
 * logging layer in a real server is, and finds the TLS session from it
 * (xtc_tls_by_fd) rather than from a table of its own.  Version and
 * cipher differ by backend, so the log goes to stderr.
 */
static void
access_log(int fd, const char *who)
{
	xtc_tls_t *tls = xtc_tls_by_fd(fd);
	const char *v, *c;

	if (tls == NULL)
		return;
	v = xtc_tls_get_version(tls);
	c = xtc_tls_get_cipher(tls);
	fprintf(stderr, "tlsfront: %s %s %s (%d-bit)\n", who, v ? v : "?",
	    c ? c : "?", xtc_tls_get_cipher_bits(tls));
}

/* The ALPN protocol the handshake chose, as a string ("-" for none). */
static void
alpn_of(xtc_tls_t *tls, char *buf, size_t cap)
{
	const unsigned char *p;
	unsigned int n;

	if (xtc_tls_get_alpn_selected(tls, &p, &n) != XTC_OK || n >= cap)
		n = 0;
	if (n == 0) {
		(void)snprintf(buf, cap, "-");
		return;
	}
	memcpy(buf, p, n);
	buf[n] = '\0';
}

/* The tls-server-end-point binding, as lowercase hex. */
static int
binding_of(xtc_tls_t *tls, char *hex, size_t cap)
{
	unsigned char h[64];
	size_t n = 0, i;
	int rc;

	if ((rc = xtc_tls_get_server_cert_hash(tls, h, sizeof h, &n)) != XTC_OK)
		return rc;
	if (2 * n + 1 > cap)
		return XTC_E_RANGE;
	for (i = 0; i < n; i++)
		(void)snprintf(hex + 2 * i, 3, "%02x", h[i]);
	return XTC_OK;
}

/* One connection: handshake under a deadline, then serve the protocol
 * ALPN chose: "line/1" answers one request line with the tenant that
 * served it and who the caller is, "echo/1" echoes one line.  A line
 * "BIND <hex>" checks the client's channel binding first. */
static void
conn_proc(void *arg)
{
	struct conn *c = arg;
	struct front *f = c->f;
	xtc_tls_t *tls = NULL;
	char line[256], reply[1024], caller[700], why[128], proto[16];
	char bind[160];
	const char *who;
	long verr = 0;
	int rc;

	if (xtc_pdict_put("conn", c) != XTC_OK ||
	    xtc_tls_create(f->dflt, c->fd, &tls) != XTC_OK)
		goto out;
	rc = xtc_tls_handshake_deadline(tls, xtc_clock_mono() + HANDSHAKE_NS);
	if (rc != XTC_OK) {
		/*
		 * The verify result names why a client certificate failed.
		 * Its text is the backend's own, so it goes to the log, and
		 * the report says only that this was the reason.
		 */
		if (rc == XTC_E_TIMEDOUT) {
			printf("server: dropped a client that did not finish "
			       "its handshake in time\n");
			f->dropped++;
			goto out;
		}
		why[0] = '\0';
		(void)xtc_tls_get_verify_error(tls, &verr, why, sizeof why);
		fprintf(stderr, "tlsfront: handshake failed: %s (%s)\n",
		    xtc_strerror(rc), verr != 0 ? why : "-");
		printf("server: refused a handshake for %s: %s\n",
		    c->tenant != NULL ? c->tenant->host : "front.test",
		    verr != 0 ? "client certificate did not verify" :
				"handshake failed");
		goto out;
	}
	who = c->tenant != NULL ? c->tenant->host : "front.test";
	if (c->tenant != NULL)
		c->tenant->conns++;
	else
		f->dflt_conns++;
	access_log(c->fd, who);
	check(xtc_tls_get_cipher_bits(tls) >= 128, "a 128-bit cipher or better");
	alpn_of(tls, proto, sizeof proto);
	if (tls_read_line(tls, c->fd, line, sizeof line) != XTC_OK)
		goto out;
	if (strncmp(line, "BIND ", 5) == 0) {
		rc = binding_of(tls, bind, sizeof bind);
		line[strcspn(line, "\n")] = '\0';
		printf("server: channel binding %s\n",
		    rc == XTC_OK && strcmp(line + 5, bind) == 0 ? "matches" :
								    "MISMATCH");
		if (tls_read_line(tls, c->fd, line, sizeof line) != XTC_OK)
			goto out;
	}
	if (strcmp(proto, "echo/1") == 0) {
		(void)tls_write_all(tls, c->fd, line);
		goto out;
	}
	identify(tls, c, caller, sizeof caller);
	(void)snprintf(reply, sizeof reply, "200 %s caller=%s\n", who,
	    caller);
	(void)tls_write_all(tls, c->fd, reply);
out:
	if (tls != NULL) {
		(void)xtc_tls_shutdown(tls); /* one close_notify attempt */
		xtc_tls_destroy(tls);        /* does not close the fd */
	}
	xtc_net_close(c->fd);
	xtc_free(c);
}

/*
 * The custom transport of the mixed port: bytes the server read before
 * it knew the connection was TLS, replayed first, then the socket.
 * Waiting is the TLS layer's caller's business, so a socket that would
 * block returns XTC_E_AGAIN and the conn proc parks on the fd.
 */
struct pushback {
	int fd;
	unsigned char head[16]; /* bytes read off the socket already */
	size_t len, off;
};

static int
pb_read(void *ud, void *buf, size_t len)
{
	struct pushback *pb = ud;
	ssize_t n;

	if (pb->off < pb->len) {
		if (len > pb->len - pb->off)
			len = pb->len - pb->off;
		memcpy(buf, pb->head + pb->off, len);
		pb->off += len;
		return (int)len;
	}
	n = recv(pb->fd, buf, len > INT32_MAX ? INT32_MAX : len, 0);
	if (n >= 0)
		return (int)n;
	return errno == EAGAIN || errno == EWOULDBLOCK ? XTC_E_AGAIN : XTC_E_IO;
}

static int
pb_write(void *ud, const void *buf, size_t len)
{
	struct pushback *pb = ud;
	ssize_t n;

	n = send(pb->fd, buf, len > INT32_MAX ? INT32_MAX : len, MSG_NOSIGNAL);
	if (n >= 0)
		return (int)n;
	return errno == EAGAIN || errno == EWOULDBLOCK ? XTC_E_AGAIN : XTC_E_IO;
}

/* Drive the handshake of a transport session: no fd of its own, so
 * xtc_tls_handshake_deadline cannot wait; the proc parks on the socket. */
static int
pb_handshake(xtc_tls_t *tls, int fd)
{
	uint32_t rev;
	int rc;

	while ((rc = xtc_tls_handshake(tls)) == XTC_E_AGAIN) {
		rc = xtc_proc_wait_fd(fd,
		    xtc_tls_wants_read(tls) ? XTC_IO_READABLE :
					      XTC_IO_WRITABLE,
		    HANDSHAKE_NS, &rev);
		if (rc != XTC_OK)
			return rc;
	}
	return rc;
}

/* One connection on the mixed port: peek at the first byte, then serve
 * one line as plaintext or over TLS. */
static void
mixed_proc(void *arg)
{
	struct conn *c = arg;
	xtc_tls_transport_t tp = XTC_TLS_TRANSPORT_INIT;
	struct pushback pb;
	xtc_tls_t *tls = NULL;
	char line[256];
	uint32_t rev;
	ssize_t n;
	size_t got;
	int rc;

	memset(&pb, 0, sizeof pb);
	pb.fd = c->fd;
	while ((n = recv(c->fd, pb.head, 1, 0)) < 0 &&
	    (errno == EAGAIN || errno == EWOULDBLOCK))
		if (xtc_proc_wait_fd(c->fd, XTC_IO_READABLE, IO_NS, &rev) !=
		    XTC_OK)
			goto out;
	if (n != 1)
		goto out;
	pb.len = 1;
	if (pb.head[0] != 0x16) {
		/* Plaintext: the rest of the line, then the answer. */
		line[0] = (char)pb.head[0];
		got = 1;
		while (got < sizeof line - 1 && line[got - 1] != '\n') {
			n = recv(c->fd, line + got, sizeof line - 1 - got, 0);
			if (n > 0)
				got += (size_t)n;
			else if (n == 0 ||
			    (errno != EAGAIN && errno != EWOULDBLOCK) ||
			    xtc_proc_wait_fd(c->fd, XTC_IO_READABLE, IO_NS,
				&rev) != XTC_OK)
				goto out;
		}
		(void)pb_write(&pb, "200 plaintext\n", 14);
		printf("server: mixed port served plaintext\n");
		goto out;
	}
	/* 0x16 is a TLS handshake record: TLS takes it from here. */
	tp.read_cb = pb_read;
	tp.write_cb = pb_write;
	tp.userdata = &pb;
	if ((rc = xtc_tls_create_transport(c->f->dflt, &tp, &tls)) != XTC_OK ||
	    (rc = pb_handshake(tls, c->fd)) != XTC_OK ||
	    (rc = tls_read_line(tls, c->fd, line, sizeof line)) != XTC_OK) {
		fprintf(stderr, "tlsfront: mixed TLS: %s\n", xtc_strerror(rc));
		goto out;
	}
	check(xtc_tls_by_fd(c->fd) == NULL, "a transport session has no fd");
	(void)tls_write_all(tls, c->fd, "200 tls\n");
	printf("server: mixed port served TLS\n");
out:
	if (tls != NULL) {
		(void)xtc_tls_shutdown(tls);
		xtc_tls_destroy(tls);
	}
	xtc_net_close(c->fd);
	xtc_free(c);
}

/* The listener: accept until the driver wakes it, one conn proc per
 * connection. */
struct listener {
	struct front *f;
	int fd;
	xtc_proc_fn serve; /* conn_proc or mixed_proc */
};

static void
listen_proc(void *arg)
{
	struct listener *l = arg;
	struct front *f = l->f;
	struct conn *c;
	uint32_t rev;
	int fd, rc;

	for (;;) {
		rc = xtc_net_accept(l->fd, &fd);
		if (rc == XTC_E_AGAIN) {
			if (xtc_proc_wait_fd(l->fd, XTC_IO_READABLE,
				XTC_FOREVER, &rev) != XTC_OK)
				return;
			if (rev & XTC_WAIT_WAKE)
				return; /* the driver is done */
			continue;
		}
		if (rc == XTC_E_INVAL)
			return; /* not a listening socket */
		if (rc != XTC_OK) {
			/* Out of descriptors or memory: the connection stays
			 * in the backlog.  Wait for one to close, and try
			 * again.  (A wake that comes meanwhile is kept for the
			 * wait above.) */
			(void)xtc_proc_sleep(10LL * 1000 * 1000);
			continue;
		}
		if ((c = xtc_calloc(1, sizeof *c)) == NULL) {
			xtc_net_close(fd);
			continue;
		}
		c->f = f;
		c->fd = fd;
		if (xtc_proc_spawn(f->loop, l->serve, c, NULL, NULL) != XTC_OK) {
			xtc_net_close(fd);
			xtc_free(c);
		}
	}
}

/* ---- the client --------------------------------------------------- */

/* Client contexts, all trusting only the test CA: no certificate of
 * their own, the operator's, and the intruder's (signed by the rogue CA),
 * then one with no certificate that speaks only echo/1. */
enum { ID_NONE, ID_OPERATOR, ID_INTRUDER, ID_ECHO, N_ID };

static xtc_tls_ctx_t *cli_ctx[N_ID];

/* A client's saved TLS session: offered on the next connection, and
 * replaced by the one that connection ends with. */
struct sess {
	unsigned char buf[4096];
	size_t len;
	int reused; /* the last handshake resumed */
};

/*
 * Connect, ask for `host` by SNI, verify the certificate names it, send
 * one request, and print what came back.  An operator sends its channel
 * binding first.  The protocol is whichever ALPN chose from the client
 * context's list.  Returns XTC_OK when a reply came back.
 */
static int
client_s(struct front *f, const char *host, int id, struct sess *ss)
{
	xtc_tls_t *tls = NULL;
	char cn[128] = "", line[256] = "", proto[16], bind[160];
	char req[200];
	int fd = -1, rc;

	rc = xtc_net_dial_deadline(XTC_NET_INET, "127.0.0.1", f->port, NULL,
	    xtc_clock_mono() + IO_NS, &fd);
	if (rc != XTC_OK)
		goto out;
	if ((rc = xtc_tls_create(cli_ctx[id], fd, &tls)) != XTC_OK ||
	    (rc = xtc_tls_set_hostname(tls, host)) != XTC_OK)
		goto out;
	if (ss != NULL && ss->len > 0 &&
	    (rc = xtc_tls_session_set(tls, ss->buf, ss->len)) != XTC_OK)
		goto out;
	rc = xtc_tls_handshake_deadline(tls, xtc_clock_mono() + HANDSHAKE_NS);
	if (rc != XTC_OK)
		goto refused;
	(void)xtc_tls_get_peer_common_name(tls, cn, sizeof cn);
	alpn_of(tls, proto, sizeof proto);
	if (id == ID_OPERATOR) {
		if ((rc = binding_of(tls, bind, sizeof bind)) != XTC_OK)
			goto refused;
		(void)snprintf(req, sizeof req, "BIND %s\n", bind);
		if ((rc = tls_write_all(tls, fd, req)) != XTC_OK)
			goto refused;
	}
	/* TLS 1.3 sends the client's certificate after the client's side of
	 * the handshake is done, so a server that refuses it says so on the
	 * first read: the request fails, not the handshake. */
	if ((rc = tls_write_all(tls, fd, "GET /\n")) != XTC_OK ||
	    (rc = tls_read_line(tls, fd, line, sizeof line)) != XTC_OK)
		goto refused;
	if (ss != NULL) {
		/*
		 * After the first read, so a TLS 1.3 ticket that the server
		 * sent just after the handshake has arrived.  A resumed
		 * session has no certificate exchange, so there is no peer
		 * name to print.
		 */
		ss->reused = xtc_tls_session_reused(tls);
		rc = xtc_tls_session_get(tls, ss->buf, sizeof ss->buf, &ss->len);
		check(rc == XTC_OK, "the client saved its session");
		printf("client %s via front %s: %s, reply %s", host, f->name,
		    ss->reused ? "resumed" : "full handshake", line);
		goto out;
	}
	printf("client %s: certificate CN=%s, %s, reply %s", host, cn, proto,
	    line);
	check(strcmp(cn, host) == 0, "certificate names the host asked for");
	goto out;
refused:
	/* Which call fails, and with which code, depends on the TLS version
	 * and backend; the outcome does not. */
	fprintf(stderr, "tlsfront: client %s: %s\n", host, xtc_strerror(rc));
	printf("client %s: refused\n", host);
out:
	if (tls != NULL) {
		(void)xtc_tls_shutdown(tls);
		xtc_tls_destroy(tls);
	}
	if (fd >= 0)
		xtc_net_close(fd);
	return rc;
}

static int
client(struct front *f, const char *host, int id)
{
	return client_s(f, host, id, NULL);
}

/* A TLS client that sends one line and expects `want` back. */
static int
client_tls_line(struct front *f, const char *host, const char *want)
{
	xtc_tls_t *tls = NULL;
	char line[64] = "";
	int fd = -1, rc;

	if ((rc = xtc_net_dial_deadline(XTC_NET_INET, "127.0.0.1", f->port,
		 NULL, xtc_clock_mono() + IO_NS, &fd)) != XTC_OK ||
	    (rc = xtc_tls_create(cli_ctx[ID_NONE], fd, &tls)) != XTC_OK ||
	    (rc = xtc_tls_set_hostname(tls, host)) != XTC_OK ||
	    (rc = xtc_tls_handshake_deadline(tls,
		 xtc_clock_mono() + HANDSHAKE_NS)) != XTC_OK ||
	    (rc = tls_write_all(tls, fd, "HELLO\n")) != XTC_OK ||
	    (rc = tls_read_line(tls, fd, line, sizeof line)) != XTC_OK)
		fprintf(stderr, "tlsfront: TLS line client: %s\n",
		    xtc_strerror(rc));
	printf("client TLS on the mixed port: reply %s", line);
	if (rc == XTC_OK && strcmp(line, want) != 0)
		rc = XTC_E_INVAL;
	if (tls != NULL) {
		(void)xtc_tls_shutdown(tls);
		xtc_tls_destroy(tls);
	}
	if (fd >= 0)
		xtc_net_close(fd);
	return rc;
}

/* ---- the driver --------------------------------------------------- */

struct run {
	struct front *f, *g; /* the two front-end instances */
	xtc_pid_t listener[3]; /* A, B, A's mixed port */
	unsigned char keys[3][XTC_TLS_TICKET_KEY_LEN]; /* generations */
};

/*
 * A client that connects and sends nothing.  It holds the connection
 * until the server gives up on it: the server's close shows as EOF.
 */
static void
stalled_client(struct front *f)
{
	char b;
	uint32_t rev;
	int fd = -1;

	if (xtc_net_dial_deadline(XTC_NET_INET, "127.0.0.1", f->port, NULL,
		xtc_clock_mono() + IO_NS, &fd) != XTC_OK)
		return;
	(void)xtc_proc_wait_fd(fd, XTC_IO_READABLE | XTC_IO_HUP,
	    2 * HANDSHAKE_NS, &rev);
	check(recv(fd, &b, 1, 0) == 0, "the server closed the stalled client");
	xtc_net_close(fd);
}

/* Give every server context of `f` the ticket keys `keys` (one or two
 * XTC_TLS_TICKET_KEY_LEN-byte keys, the current one first).  Every one,
 * because the SNI swap moves a handshake to a tenant's context. */
static int
front_keys(struct front *f, const void *keys, size_t len)
{
	int rc, i;

	if ((rc = xtc_tls_ctx_set_ticket_keys(f->dflt, keys, len)) != XTC_OK)
		return rc;
	for (i = 0; i < N_TENANT; i++)
		if ((rc = xtc_tls_ctx_set_ticket_keys(f->tenants[i].ctx, keys,
			 len)) != XTC_OK)
			return rc;
	return XTC_OK;
}

/*
 * Resumption across the two instances, then a two-step key rotation on
 * both.  Each step prints whether the handshake resumed.
 */
static void
resumption(struct run *r)
{
	static struct sess ss;
	unsigned char pair[2 * XTC_TLS_TICKET_KEY_LEN];
	int rc;

	/* Both instances start with key generation 0. */
	if ((rc = front_keys(r->f, r->keys[0], XTC_TLS_TICKET_KEY_LEN)) !=
		XTC_OK ||
	    (rc = front_keys(r->g, r->keys[0], XTC_TLS_TICKET_KEY_LEN)) !=
		XTC_OK) {
		/* Only OpenSSL loads explicit keys; elsewhere say so. */
		printf("resumption: skipped (%s)\n", xtc_strerror(rc));
		return;
	}
	check(client_s(r->f, "beta.test", ID_NONE, &ss) == XTC_OK &&
		!ss.reused, "first contact is a full handshake");
	check(client_s(r->g, "beta.test", ID_NONE, &ss) == XTC_OK &&
		ss.reused, "the other instance resumes it");

	/* Rotate: generation 1 is current, 0 still decrypts.  The client
	 * holds a ticket under generation 0, and the server reissues it
	 * under 1. */
	memcpy(pair, r->keys[1], XTC_TLS_TICKET_KEY_LEN);
	memcpy(pair + XTC_TLS_TICKET_KEY_LEN, r->keys[0],
	    XTC_TLS_TICKET_KEY_LEN);
	check(front_keys(r->f, pair, sizeof pair) == XTC_OK &&
		front_keys(r->g, pair, sizeof pair) == XTC_OK, "rotate to 1");
	check(client_s(r->f, "beta.test", ID_NONE, &ss) == XTC_OK &&
		ss.reused, "a ticket under the outgoing key still resumes");

	/* Rotate again: generation 2 current, 1 decrypts, 0 is gone.  The
	 * ticket from the last step is under 1, so it resumes; a ticket
	 * under 0 would not. */
	memcpy(pair, r->keys[2], XTC_TLS_TICKET_KEY_LEN);
	memcpy(pair + XTC_TLS_TICKET_KEY_LEN, r->keys[1],
	    XTC_TLS_TICKET_KEY_LEN);
	check(front_keys(r->f, pair, sizeof pair) == XTC_OK &&
		front_keys(r->g, pair, sizeof pair) == XTC_OK, "rotate to 2");
	check(client_s(r->g, "beta.test", ID_NONE, &ss) == XTC_OK &&
		ss.reused, "the reissued ticket resumes after the rotation");

	/* Drop every key the client's ticket could be under. */
	check(front_keys(r->g, r->keys[0], XTC_TLS_TICKET_KEY_LEN) == XTC_OK,
	    "keys replaced");
	check(client_s(r->g, "beta.test", ID_NONE, &ss) == XTC_OK &&
		!ss.reused, "a ticket under a dropped key falls back to full");
}

/* A plaintext client, then a TLS client, on the mixed port. */
static void
mixed(struct front *f)
{
	struct front m = *f;
	char line[64];
	uint32_t rev;
	ssize_t n;
	size_t got = 0;
	int fd = -1;

	if (xtc_net_dial_deadline(XTC_NET_INET, "127.0.0.1", f->mixed_port,
		NULL, xtc_clock_mono() + IO_NS, &fd) == XTC_OK &&
	    send(fd, "HELLO\n", 6, MSG_NOSIGNAL) == 6) {
		while (got < sizeof line - 1) {
			n = recv(fd, line + got, sizeof line - 1 - got, 0);
			if (n > 0)
				got += (size_t)n;
			else if (n == 0 ||
			    xtc_proc_wait_fd(fd, XTC_IO_READABLE, IO_NS,
				&rev) != XTC_OK)
				break;
			if (got > 0 && line[got - 1] == '\n')
				break;
		}
	}
	line[got] = '\0';
	printf("client plaintext on the mixed port: reply %s", line);
	check(strcmp(line, "200 plaintext\n") == 0, "plaintext on mixed");
	if (fd >= 0)
		xtc_net_close(fd);

	/* The TLS client is the ordinary one, dialing the other port. */
	m.port = f->mixed_port;
	check(client_tls_line(&m, "front.test", "200 tls\n") == XTC_OK,
	    "TLS on mixed");
}

/* Put the descriptor limit back, after the listener has met it. */
static void
limit_back_proc(void *arg)
{
	(void)xtc_proc_sleep(50 * MS);
	(void)setrlimit(RLIMIT_NOFILE, arg);
}

/* A client while the process has one descriptor left: the client's end
 * of the connection takes it, so the listener cannot accept the other.
 * It must try again, and serve the client once it can. */
static void
out_of_fds(struct front *f)
{
	static struct rlimit was; /* limit_back_proc may outlast this call */
	struct rlimit one;
	int fd = dup(f->listen_fd); /* the lowest free number */

	if (fd < 0 || getrlimit(RLIMIT_NOFILE, &was) != 0 ||
	    xtc_proc_spawn(f->loop, limit_back_proc, &was, NULL, NULL) !=
	    XTC_OK) {
		failures++;
		return;
	}
	(void)close(fd);
	one = was;
	one.rlim_cur = (rlim_t)fd + 1;
	/* Valgrind's accept() takes a connection over the limit and drops it. */
	if (getenv("XTC_UNDER_VALGRIND") == NULL)
		check(setrlimit(RLIMIT_NOFILE, &one) == 0, "lower the limit");
	check(client(f, "front.test", ID_NONE) == XTC_OK,
	    "served after the listener ran out of descriptors");
	(void)setrlimit(RLIMIT_NOFILE, &was);
}

/* Run the scenarios one at a time, then stop the listeners. */
static void
driver_proc(void *arg)
{
	struct run *r = arg;
	struct front *f = r->f;

	check(client(f, "alpha.test", ID_NONE) == XTC_OK, "alpha handshake");
	check(client(f, "beta.test", ID_NONE) == XTC_OK, "beta handshake");
	check(f->tenants[0].conns == 1 && f->tenants[1].conns == 1,
	    "each tenant served its own handshake");
	check(client(f, "front.test", ID_NONE) == XTC_OK, "default handshake");
	check(client(f, "beta.test", ID_ECHO) == XTC_OK, "echo/1 by ALPN");
	check(f->dflt_conns == 1, "a name no tenant serves keeps the default");
	check(client(f, "admin.test", ID_OPERATOR) == XTC_OK,
	    "operator on admin");
	check(client(f, "admin.test", ID_NONE) == XTC_OK,
	    "anonymous on admin");
	check(client(f, "admin.test", ID_INTRUDER) != XTC_OK,
	    "intruder refused");
	check(f->tenants[T_ADMIN].conns == 2, "admin served two handshakes");
	check(f->tenants[1].conns == 2, "beta served line/1 and echo/1");
	stalled_client(f);
	check(f->dropped == 1, "the stalled handshake was dropped");
	resumption(r);
	mixed(f);
	out_of_fds(f);
	(void)xtc_proc_wake(r->listener[0]);
	(void)xtc_proc_wake(r->listener[1]);
	(void)xtc_proc_wake(r->listener[2]);
}

/* ---- set-up ------------------------------------------------------- */

/* A server context presenting the certificate `cn`.  With `mtls` it
 * asks for a client certificate and verifies it against the test CA. */
static int
server_ctx(const char *cn, int mtls, xtc_tls_ctx_t **out)
{
	xtc_tls_opts_t o = XTC_TLS_OPTS_INIT;
	char cert[PATH_CAP], key[PATH_CAP], ca[PATH_CAP];

	o.cert_file = path(cert, cn, ".pem");
	o.key_file = path(key, cn, ".key");
	o.min_version = XTC_TLS_VER_12;
	o.alpn_protos = ALPN_PROTOS;
	o.session_tickets = 300; /* a ticket is good for five minutes */
	if (mtls) {
		o.ca_file = path(ca, "ca", ".pem");
		o.verify_peer_mode = XTC_TLS_VERIFY_REQUEST;
	}
	return xtc_tls_ctx_create(XTC_TLS_SERVER, &o, out);
}

/* A client context trusting the test CA, offering the ALPN list `alpn`,
 * presenting `stem`'s certificate when stem is not NULL. */
static int
client_ctx(const char *stem, const char *alpn, xtc_tls_ctx_t **out)
{
	xtc_tls_opts_t o = XTC_TLS_OPTS_INIT;
	char cert[PATH_CAP], key[PATH_CAP], ca[PATH_CAP];

	o.ca_file = path(ca, "ca", ".pem");
	o.min_version = XTC_TLS_VER_12;
	o.alpn_protos = alpn;
	if (stem != NULL) {
		o.cert_file = path(cert, stem, ".pem");
		o.key_file = path(key, stem, ".key");
	}
	return xtc_tls_ctx_create(XTC_TLS_CLIENT, &o, out);
}

/* A loopback listener on a kernel-picked port; its port in *port. */
static int
listen_any(int *fd, int *port)
{
	struct sockaddr_in sa;
	socklen_t len = sizeof sa;
	int rc;

	if ((rc = xtc_net_listen_backlog(XTC_NET_INET, "127.0.0.1", 0, NULL,
		 16, fd)) != XTC_OK)
		return rc;
	if (getsockname(*fd, (struct sockaddr *)&sa, &len) != 0)
		return XTC_E_IO;
	*port = ntohs(sa.sin_port);
	return xtc_net_setnonblock(*fd);
}

/* Build every context and the listener, and with `mixed` the
 * plaintext-or-TLS listener too. */
static int
front_open(struct front *f, int mixed)
{
	int rc, i;

	f->tenants[0].host = cert_cn[CERT_ALPHA];
	f->tenants[1].host = cert_cn[CERT_BETA];
	f->tenants[T_ADMIN].host = cert_cn[CERT_ADMIN];
	if ((rc = server_ctx(cert_cn[CERT_FRONT], 0, &f->dflt)) != XTC_OK)
		return rc;
	for (i = 0; i < N_TENANT; i++)
		if ((rc = server_ctx(f->tenants[i].host, i == T_ADMIN,
			 &f->tenants[i].ctx)) != XTC_OK)
			return rc;
	if ((rc = xtc_tls_ctx_set_sni_cb(f->dflt, pick_tenant, f)) != XTC_OK)
		return rc;
	if ((rc = listen_any(&f->listen_fd, &f->port)) != XTC_OK)
		return rc;
	return mixed ? listen_any(&f->mixed_fd, &f->mixed_port) : XTC_OK;
}

/* The client contexts, shared by every client. */
static int
clients_open(void)
{
	int rc;

	if ((rc = client_ctx(NULL, ALPN_PROTOS, &cli_ctx[ID_NONE])) != XTC_OK ||
	    (rc = client_ctx(cert_cn[CERT_OPERATOR], ALPN_PROTOS,
		 &cli_ctx[ID_OPERATOR])) != XTC_OK ||
	    (rc = client_ctx("intruder.ops", ALPN_PROTOS,
		 &cli_ctx[ID_INTRUDER])) != XTC_OK ||
	    (rc = client_ctx(NULL, "\x06" "echo/1", &cli_ctx[ID_ECHO])) != XTC_OK)
		return rc;
	return XTC_OK;
}

/*
 * Ticket keys for the run: three generations from /dev/urandom.  A real
 * deployment derives or distributes them like a private key, the same
 * set to every instance behind one address, and never logs them.
 */
static int
make_ticket_keys(struct run *r)
{
	FILE *rnd = fopen("/dev/urandom", "rb");
	size_t n = 0;

	if (rnd != NULL) {
		n = fread(r->keys, 1, sizeof r->keys, rnd);
		fclose(rnd);
	}
	return n == sizeof r->keys ? XTC_OK : XTC_E_IO;
}

static void
front_close(struct front *f)
{
	int i;

	if (f->listen_fd >= 0)
		xtc_net_close(f->listen_fd);
	if (f->mixed_fd >= 0)
		xtc_net_close(f->mixed_fd);
	for (i = 0; i < N_TENANT; i++)
		xtc_tls_ctx_destroy(f->tenants[i].ctx);
	xtc_tls_ctx_destroy(f->dflt);
}

int
main(int argc, char **argv)
{
	struct front f, g;
	struct listener l[3];
	struct run r;
	xtc_loop_t *loop = NULL;
	int rc, i, status = 1;

	if (argc > 1) {
		printf("usage: %s\n"
		       "Serves several TLS tenants on one loopback port "
		       "(SNI), drives clients against it, and exits 0 iff "
		       "every check holds.\n",
		    argv[0]);
		return strcmp(argv[1], "--help") == 0 ? 0 : 2;
	}
	(void)signal(SIGPIPE, SIG_IGN);
	memset(&f, 0, sizeof f);
	memset(&g, 0, sizeof g);
	memset(&r, 0, sizeof r);
	f.listen_fd = g.listen_fd = f.mixed_fd = g.mixed_fd = -1;
	f.name = "A";
	g.name = "B";
	(void)snprintf(dir, sizeof dir, "tlsfront.XXXXXX");
	if (mkdtemp(dir) == NULL) {
		perror("tlsfront: mkdtemp");
		return 1;
	}
	if (sh("openssl version >/dev/null 2>&1") != 0 || make_certs() != 0) {
		printf("skipped: the openssl CLI is needed to make test "
		       "certificates\n");
		status = 0;
		goto out;
	}
	rc = front_open(&f, 1);
	if (rc == XTC_OK)
		rc = front_open(&g, 0);
	if (rc == XTC_OK)
		rc = clients_open();
	if (rc == XTC_OK)
		rc = make_ticket_keys(&r);
	if (rc == XTC_E_NOSYS) {
		printf("skipped: libxtc was built without TLS\n");
		status = 0;
		goto out;
	}
	if (rc != XTC_OK || (rc = xtc_loop_create(&loop)) != XTC_OK) {
		fprintf(stderr, "tlsfront: set-up: %s\n", xtc_strerror(rc));
		goto out;
	}
	f.loop = g.loop = loop;
	r.f = &f;
	r.g = &g;
	l[0] = (struct listener){ &f, f.listen_fd, conn_proc };
	l[1] = (struct listener){ &g, g.listen_fd, conn_proc };
	l[2] = (struct listener){ &f, f.mixed_fd, mixed_proc };
	for (i = 0; i < 3; i++)
		if (xtc_proc_spawn(loop, listen_proc, &l[i], NULL,
			&r.listener[i]) != XTC_OK)
			goto out;
	if (xtc_proc_spawn(loop, driver_proc, &r, NULL, NULL) != XTC_OK)
		goto out;
	if ((rc = xtc_loop_run(loop)) != XTC_OK)
		fprintf(stderr, "tlsfront: loop: %s\n", xtc_strerror(rc));
	else
		status = failures == 0 ? 0 : 1;
out:
	if (loop != NULL)
		xtc_loop_destroy(loop);
	front_close(&f);
	front_close(&g);
	for (i = 0; i < N_ID; i++)
		xtc_tls_ctx_destroy(cli_ctx[i]); /* after every connection */
	memset(r.keys, 0, sizeof r.keys);
	remove_certs();
	printf("%s\n", status == 0 ? "OK" : "FAIL");
	return status;
}
