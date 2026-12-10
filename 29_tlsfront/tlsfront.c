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
 * own certificate.  Each connection is an xtc_proc; every TLS wait parks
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

#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#include "xtc.h"

#define MS (1000LL * 1000)
#define HANDSHAKE_NS (2000 * MS) /* a client gets 2 s to finish TLS */
#define IO_NS (2000 * MS)        /* and 2 s per read or write after it */
#define PATH_CAP 512

/* The certificates the program makes, by file stem.  "front" is the
 * front end's own (the default); the tenants each have one. */
enum { CERT_FRONT, CERT_ALPHA, CERT_BETA, N_CERT };

static const char *const cert_cn[N_CERT] = { "front.test", "alpha.test",
	"beta.test" };

/* A tenant: the host name it serves, its context, and its traffic. */
struct tenant {
	const char *host;
	xtc_tls_ctx_t *ctx;
	int conns; /* handshakes that selected it */
};

#define N_TENANT 2

/* The front end: the default context, the tenants, the listener. */
struct front {
	xtc_tls_ctx_t *dflt;
	struct tenant tenants[N_TENANT];
	xtc_loop_t *loop; /* the conn procs run here */
	int listen_fd;
	int port;
	int dflt_conns; /* handshakes that kept the default */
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
 * A certificate for `cn` (also its subjectAltName), signed by the test
 * CA, with a fixed serial so the output does not change between runs.
 */
static int
make_leaf(const char *cn, int serial)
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
	    path(ca, "ca", ".pem"), path(cakey, "ca", ".key"), serial, ext,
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
		if (make_leaf(cert_cn[i], 1001 + i) != 0)
			return -1;
	return 0;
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

/* One connection: handshake under a deadline, answer one request line
 * with the name of the tenant that served it, close. */
static void
conn_proc(void *arg)
{
	struct conn *c = arg;
	struct front *f = c->f;
	xtc_tls_t *tls = NULL;
	char line[256], reply[320];
	const char *who;
	int rc;

	if (xtc_pdict_put("conn", c) != XTC_OK ||
	    xtc_tls_create(f->dflt, c->fd, &tls) != XTC_OK)
		goto out;
	rc = xtc_tls_handshake_deadline(tls, xtc_clock_mono() + HANDSHAKE_NS);
	if (rc != XTC_OK) {
		fprintf(stderr, "tlsfront: handshake failed: %s\n",
		    xtc_strerror(rc));
		goto out;
	}
	who = c->tenant != NULL ? c->tenant->host : "front.test";
	if (c->tenant != NULL)
		c->tenant->conns++;
	else
		f->dflt_conns++;
	fprintf(stderr, "tlsfront: %s %s %s\n", who,
	    xtc_tls_get_version(tls) ? xtc_tls_get_version(tls) : "?",
	    xtc_tls_get_cipher(tls) ? xtc_tls_get_cipher(tls) : "?");
	if (tls_read_line(tls, c->fd, line, sizeof line) != XTC_OK)
		goto out;
	(void)snprintf(reply, sizeof reply, "200 %s\n", who);
	(void)tls_write_all(tls, c->fd, reply);
out:
	if (tls != NULL) {
		(void)xtc_tls_shutdown(tls); /* one close_notify attempt */
		xtc_tls_destroy(tls);        /* does not close the fd */
	}
	xtc_net_close(c->fd);
	xtc_free(c);
}

/* The listener: accept until the driver closes the listening socket,
 * one conn proc per connection. */
static void
listen_proc(void *arg)
{
	struct front *f = arg;
	struct conn *c;
	uint32_t rev;
	int fd, rc;

	for (;;) {
		rc = xtc_net_accept(f->listen_fd, &fd);
		if (rc == XTC_E_AGAIN) {
			if (xtc_proc_wait_fd(f->listen_fd, XTC_IO_READABLE, -1,
				&rev) != XTC_OK)
				return;
			if (rev & XTC_WAIT_WAKE)
				return; /* the driver is done */
			continue;
		}
		if (rc != XTC_OK)
			return;
		if ((c = xtc_calloc(1, sizeof *c)) == NULL) {
			xtc_net_close(fd);
			continue;
		}
		c->f = f;
		c->fd = fd;
		if (xtc_proc_spawn(f->loop, conn_proc, c, NULL,
			NULL) != XTC_OK) {
			xtc_net_close(fd);
			xtc_free(c);
		}
	}
}

/* ---- the client --------------------------------------------------- */

/* A client context that trusts only the test CA. */
static xtc_tls_ctx_t *cli_ctx;

/*
 * Connect, ask for `host` by SNI, verify the certificate names it, send
 * one request, and print what came back.  Returns the handshake's code.
 */
static int
client(struct front *f, const char *host)
{
	xtc_tls_t *tls = NULL;
	char cn[128] = "", line[256] = "";
	int fd = -1, rc;

	rc = xtc_net_dial_deadline(XTC_NET_INET, "127.0.0.1", f->port, NULL,
	    xtc_clock_mono() + IO_NS, &fd);
	if (rc != XTC_OK)
		goto out;
	if ((rc = xtc_tls_create(cli_ctx, fd, &tls)) != XTC_OK ||
	    (rc = xtc_tls_set_hostname(tls, host)) != XTC_OK)
		goto out;
	rc = xtc_tls_handshake_deadline(tls, xtc_clock_mono() + HANDSHAKE_NS);
	if (rc != XTC_OK) {
		printf("client %s: handshake refused (%s)\n", host,
		    xtc_strerror(rc));
		goto out;
	}
	(void)xtc_tls_get_peer_common_name(tls, cn, sizeof cn);
	if ((rc = tls_write_all(tls, fd, "GET /\n")) != XTC_OK ||
	    (rc = tls_read_line(tls, fd, line, sizeof line)) != XTC_OK)
		goto out;
	printf("client %s: certificate CN=%s, reply %s", host, cn, line);
	check(strcmp(cn, host) == 0, "certificate names the host asked for");
out:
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
	struct front *f;
	xtc_pid_t listener;
};

/* Run the scenarios one at a time, then stop the listener. */
static void
driver_proc(void *arg)
{
	struct run *r = arg;
	struct front *f = r->f;

	check(client(f, "alpha.test") == XTC_OK, "alpha handshake");
	check(client(f, "beta.test") == XTC_OK, "beta handshake");
	check(f->tenants[0].conns == 1 && f->tenants[1].conns == 1,
	    "each tenant served its own handshake");
	(void)xtc_proc_wake(r->listener);
}

/* ---- set-up ------------------------------------------------------- */

/* A server context presenting the certificate `cn`. */
static int
server_ctx(const char *cn, xtc_tls_ctx_t **out)
{
	xtc_tls_opts_t o = XTC_TLS_OPTS_INIT;
	char cert[PATH_CAP], key[PATH_CAP];

	o.cert_file = path(cert, cn, ".pem");
	o.key_file = path(key, cn, ".key");
	o.min_version = XTC_TLS_VER_12;
	return xtc_tls_ctx_create(XTC_TLS_SERVER, &o, out);
}

/* Build every context and the listener (port 0: the kernel picks). */
static int
front_open(struct front *f)
{
	xtc_tls_opts_t co = XTC_TLS_OPTS_INIT;
	struct sockaddr_in sa;
	socklen_t len = sizeof sa;
	char ca[PATH_CAP];
	int rc, i;

	f->listen_fd = -1;
	f->tenants[0].host = cert_cn[CERT_ALPHA];
	f->tenants[1].host = cert_cn[CERT_BETA];
	if ((rc = server_ctx(cert_cn[CERT_FRONT], &f->dflt)) != XTC_OK)
		return rc;
	for (i = 0; i < N_TENANT; i++)
		if ((rc = server_ctx(f->tenants[i].host,
			 &f->tenants[i].ctx)) != XTC_OK)
			return rc;
	if ((rc = xtc_tls_ctx_set_sni_cb(f->dflt, pick_tenant, f)) != XTC_OK)
		return rc;
	co.ca_file = path(ca, "ca", ".pem");
	co.min_version = XTC_TLS_VER_12;
	if ((rc = xtc_tls_ctx_create(XTC_TLS_CLIENT, &co, &cli_ctx)) != XTC_OK)
		return rc;
	if ((rc = xtc_net_listen_backlog(XTC_NET_INET, "127.0.0.1", 0, NULL,
		 16, &f->listen_fd)) != XTC_OK)
		return rc;
	if (getsockname(f->listen_fd, (struct sockaddr *)&sa, &len) != 0)
		return XTC_E_IO;
	f->port = ntohs(sa.sin_port);
	return xtc_net_setnonblock(f->listen_fd);
}

static void
front_close(struct front *f)
{
	int i;

	if (f->listen_fd >= 0)
		xtc_net_close(f->listen_fd);
	xtc_tls_ctx_destroy(cli_ctx); /* after every connection */
	for (i = 0; i < N_TENANT; i++)
		xtc_tls_ctx_destroy(f->tenants[i].ctx);
	xtc_tls_ctx_destroy(f->dflt);
}

int
main(int argc, char **argv)
{
	struct front f;
	struct run r;
	xtc_loop_t *loop = NULL;
	int rc, status = 1;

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
	f.listen_fd = -1;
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
	rc = front_open(&f);
	if (rc == XTC_E_NOSYS) {
		printf("skipped: libxtc was built without TLS\n");
		status = 0;
		goto out;
	}
	if (rc != XTC_OK || (rc = xtc_loop_create(&loop)) != XTC_OK) {
		fprintf(stderr, "tlsfront: set-up: %s\n", xtc_strerror(rc));
		goto out;
	}
	f.loop = loop;
	r.f = &f;
	if (xtc_proc_spawn(loop, listen_proc, &f, NULL, &r.listener) !=
		XTC_OK ||
	    xtc_proc_spawn(loop, driver_proc, &r, NULL, NULL) != XTC_OK)
		goto out;
	if ((rc = xtc_loop_run(loop)) != XTC_OK)
		fprintf(stderr, "tlsfront: loop: %s\n", xtc_strerror(rc));
	else
		status = failures == 0 ? 0 : 1;
out:
	if (loop != NULL)
		xtc_loop_destroy(loop);
	front_close(&f);
	remove_certs();
	printf("%s\n", status == 0 ? "OK" : "FAIL");
	return status;
}
