# 31_discod -- a service-discovery daemon

`discod.c` keeps track of which services run on a host and where.  It runs
the daemon and simulated services and tools in one process, on loopback,
and checks what each side saw.

```sh
make 31_discod && ./31_discod          # from a libxtc build tree
make XTC_BUILD=../../build_unix test   # from this directory
```

POSIX only (UNIX-domain sockets with peer credentials).  `make check` in
the libxtc build tree runs it and compares its output with
`expected.txt`.  It makes one socket file, `discod.<pid>.sock`, in the
current directory and removes it at exit.

## What it shows

**Heartbeats over UDP.**  A service announces itself with a datagram
`svc NAME PORT` every 100 ms (`xtc_net_udp_socket`,
`xtc_net_udp_sendto`).  The listener takes them (`xtc_net_udp_recvfrom`,
parking on the socket between bursts) and accepts only datagrams from
loopback.

**An instance is a proc with a lease.**  Each new instance is a dynamic
child of a supervisor (`xtc_sup_add_child`, `XTC_RESTART_TEMPORARY`).  Its
proc registers under the service's key with `XTC_REG_DUP` (many instances
per name) and `XTC_REG_MONITOR` (the registry's reaper, `xtc_reg_reaper`,
drops the entry when the proc ends), and renews its lease on every beat.
When the beats stop for half a second the proc returns and the entry goes.
Lookups walk the key (`xtc_reg_visit`, `xtc_reg_members`).

**A control socket that knows who is asking.**  Tools connect to a UNIX
socket (`xtc_net_unix_listen`, `xtc_net_unix_dial`) and send one framed
query (`xtc_net_send_frame`, or `xtc_net_unix_send_creds` for a query that
changes something).  The server reads the first message with
`xtc_net_unix_recv_creds`, which reports the peer's uid and gid from the
kernel, and allows `drop NAME PORT` only to the user discod runs as.
`who NAME` is answered in one frame built from a header and a line per
instance, sent from where they lie (`xtc_net_send_framev`).

When the platform cannot name the sender, `xtc_net_unix_recv_creds`
fails closed: it still hands over the bytes, but returns an error and
reports the uid as `UINT32_MAX`, so discod answers `who` and refuses
`drop`.  Before libxtc 2.8 (2.1.14 on the LTS line) the call returned
success with uid 0 there, which cannot be told from root, so discod
grants only on a call that succeeded and named its own uid (root
included, when discod runs as root).

**Health checks under a deadline.**  Before an instance is listed as
healthy, discod resolves its host (`xtc_dns_resolve`, which on a loop runs
on the blocking pool, or `xtc_dns_resolve_deadline` for a name that may
hang) and dials it with keepalive asked for (`xtc_net_dial_deadline`).
`xtc_net_apply_tcp_opts_ex` reports which knobs the platform took, so the
log says "keepalive 5 s" only when it is true.

**Watchers through a process group.**  Load balancers join
`watch:search` (`xtc_pg_subscribe`) and hear of every arrival and
departure as one message to all members (`xtc_pg_send`).  After the lease
sweep discod asks them to re-check with a bare wake (`xtc_pg_wake`), which
queues nothing.  A watcher parks in `xtc_proc_wait_fd` on its own traffic,
which ends with `XTC_WAIT_MAILBOX` for a message and with `XTC_WAIT_WAKE`
for the wake.  Note that it does not park in `xtc_recv`: that absorbs a
wake and keeps waiting.

## Design choices

* **A proc per instance.**  The lease is the proc's receive timeout, and
  the registry entry dies with the proc, so there is no sweep loop over a
  table and no entry that outlives its instance.
* **Credentials from the kernel.**  The client says nothing about who it
  is; the server asks the kernel about the connection.
* **One frame per answer.**  A tool reads exactly one reply, whatever its
  length, and the server never assembles the pieces into one buffer.

## Alternatives not chosen

* **A TTL sweep over a shared table.**  It needs a lock or one owner, and
  a timer; the per-instance proc gets both from the runtime.
* **Polling the registry from the load balancer.**  It costs a walk per
  poll and still learns of a change late; a process group pushes it.
* **TCP for heartbeats.**  A connection per service per host is state to
  manage for a message whose loss the next beat repairs.
