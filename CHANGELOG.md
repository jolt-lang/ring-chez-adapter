# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Ring's protocol libraries are pinned to 1.15.6.

## [0.13.1] - 2026-12-06

### Changed

- jolt-crypto is pinned to 0.6.0 and http-client to 0.1.13.

### Fixed

- Picks up jolt-crypto's deflate fix: `uncompress` threw `EOFException` on about one zlib input in 65536 instead of falling back to zlib.

## [0.13.0] - 2026-11-30

### Added

- The adapter depends on ring-websocket-protocols and ring-core-protocols (ring 1.15.5) and implements them, so code written against Ring runs on it unchanged.
- A Ring handler can answer an upgrade request with `{:ring.websocket/listener l}` (and `:ring.websocket/protocol`) when no `:ws-handler` is set. Map and protocol listeners, `PingListener`, `ByteBuffer` binary data, close codes and `on-error` with a 1011 close are supported.
- Sessions implement `Socket` and `AsyncSocket`, so `ring.websocket`'s `send`, `ping`, `pong`, `close` and `open?` work on them, `:ws-handler` sessions included.
- `recv!`'s `:close` result carries `:code` and `:reason`.
- A body with no fast path of its own that satisfies `StreamableResponseBody` is written through `write-body-to-stream`: Content-Length when it closes unflushed, chunked once it flushes or passes 64 KiB.

## [0.12.1] - 2026-11-29

### Fixed

- `force-stop!` and `stop-server` check their teardown syscalls. The bindings answer `[result error]`, so a failed shutdown or close used to pass for a socket taken down. A failed shutdown puts the fd back to `:open`, a failed close leaves `:failed`, and both are `:stop` faults. ENOTCONN from shutdown is not a failure.
- An owner whose shutdown failed is not out of service until its close works (`:closing-unshut`). When that close fails too, the socket may still be open (`:failed-unshut`) and no stop calls it done. The same holds for a listen fd, and `stop-server` waits for a listen fd close in progress.
- A failed shutdown no longer strands the fd. The owner's shutdown before its close is best-effort, since nobody else may close the fd.
- Every stop pass ends by waiting out a connection another caller is still shutting down, so `stop-server` can't return while that connection is served.
- A connection accepted as the server stops is closed with a checked close. A failure is counted in `:strays`, which keeps `stopped?` false, and so does a close that fails for a connection whose peer address can't be read.
- `stop-server` throws a `:ring-chez/teardown` ex-info for a listen fd or stray whose close failed on another thread, instead of returning nil.
- `force-stop!` answers `:stopped` only for a check that ends inside its budget, and it doesn't scan after its deadline.
- The fibers acceptor reads `running?` again after giving back its claim, and releases a connection a stop passed over instead of handing it to a spawn.
- The lost-connection 503 is sent non-blocking, and sends nothing when the socket can't be made non-blocking.

## [0.12.0] - 2026-11-28

### Added

- `force-stop!`, a bounded stop that skips the drain and shares one teardown with `stop-server`. It answers `:stopped` only once every listen fd is released and every connection is shut down, else `:incomplete`. `:timeout-ms` defaults to 5000, the same as `stop-server`'s drain, and there is a one-argument arity. An explicit nil, negative or fractional budget is refused.

### Changed

- Stopping a server uses one state per fd: a non-owner's shutdown and `forget!` run inside `:downing`, and the owner waits for them before it closes the number. An acceptor frees its own listen fd as it leaves. Every stop shares one teardown whose steps run once per resource, so concurrent or repeated stops close no fd and free no TLS context twice. The TLS context is freed when the server's last connection is released.

## [0.11.1] - 2026-11-25

### Changed

- Maintenance release with no change to the library.

## [0.11.0] - 2026-11-25

### Changed

- On the threads strategy a worker parks an idle plaintext keep-alive connection on a set watched by one poller thread, which hands it back to the pool when it becomes readable and closes it at the keep-alive deadline. Before, a worker sat on its idle connection, so the server could serve only as many idle connections as it had workers, and `ab -k -c 100` against the default pool fell to 2-3k req/s. TLS connections keep the old worker-bound path. See RFC-0017.
- A worker watches its connection for up to 50ms after answering before it parks, and parks at once when another connection is waiting for a worker.

### Fixed

- A lost poller wake. `drain-wake!` lowered the wake flag before draining, so a park that wrote during the drain lost its byte and every request on a parked connection then waited a full 250ms slice.
- A worker swallowed a fault thrown by `conn-release!`.

## [0.10.1] - 2026-11-11

### Added

- `:tls` takes `:client-ca-file` (a PEM file of the CAs a client certificate must chain to) and `:client-auth`. `:need` fails a handshake without a good certificate and `:want` asks for one and verifies it if sent. `:client-ca-file` without `:client-auth` is refused.

### Fixed

- A client certificate that verified but couldn't be read is recorded as a `:tls-peer-cert` fault, printed and counted in `server-stats`. Before, the client got a bare close and the operator got nothing.
- `:client-auth false` was refused. `nil` and `false` now both mean off.
- A failing `(require 'jolt.crypto)` is reported as a `:tls` refusal instead of a bare require error.

## [0.10.0] - 2026-11-11

### Added

- zstd Content-Encoding alongside gzip. `wrap-compress` negotiates zstd or gzip per request and prefers zstd on a tie. It binds the system libzstd through `jolt.ffi` as an optional native, the way zlib is. The defaults are level 1 with a 512 KB window, both settable under `:zstd`, and the window is capped at the 8 MB RFC 9659 allows. Streams are the reason for it: deflate's 32 KB window can't reach a previous render once a page outgrows it, so a re-rendered 98 KB page costs 21 KB per event over gzip and 25 octets over zstd.

### Changed

- `wrap-gzip` delegates to `wrap-compress` limited to gzip.

## [0.9.1] - 2026-11-09

### Changed

- jolt-crypto is pinned to v0.2.1, which marks its OpenSSL natives `:optional`, so a server that never uses TLS starts on a host without OpenSSL. multipart is pinned to v0.1.3, which reports finished parts as complete.

### Fixed

- The websocket handshake computes its SHA-1 without `jolt.crypto`, so every server no longer loads OpenSSL, and websockets work on a host without it.
- SSE: `event-response` accepts event maps on the channel and formats them itself. The README's example put maps on the channel, and the first one threw after the head was out, so curl saw the transfer closed mid-chunk.
- A chunk that can't be framed goes to `:on-failure` with kind `:stream` instead of vanishing.

## [0.9.0] - 2026-11-05

### Added

- HTTPS and wss with `:tls`. OpenSSL runs as a codec over memory BIOs and ciphertext moves over each strategy's existing I/O, so the idle poll, SO_RCVTIMEO and the sweeper's deadlines apply unchanged and both strategies share one implementation. `ring-chez.tls` loads only when `:tls` is set, so a plain server still doesn't pull in OpenSSL. (#63)
- The README documents tuning the fiber carrier count. (#64)

### Fixed

- Plain websocket sends are serialized, where a short write from one thread could have another's frame written into the middle of it.

## [0.8.2] - 2026-11-05

### Added

- `:handler-on-fiber` runs a synchronous handler on the connection's fiber under `:fibers`, skipping the thread handoff. Plaintext with `ab -k -c 8` goes from 21k to 38k req/s. It is off by default because a handler that blocks in a foreign call holds its carrier. (#60)

### Changed

- The response path does less repeated work. `send-all` allocates only what the payload needs and reads take a buffer from a small pool, where each request used to zero 64 KB twice. Plaintext on threads goes from about 34.7k to 46.3k req/s. (#58)
- Framing is decided in one pass over the head, validated by offset against a token table. `resolve-framing` goes from 13.6 to 4.3 us and `request->ring` from 12.2 to 5.5 us. The old implementation stays in the test as an oracle. (#58)
- A request no longer runs `head-malformed?` twice, connection tokens no longer go through a regex, and `head->string` finds the handler's Connection header in the pass that writes it. (#61)

## [0.8.1] - 2026-11-05

### Changed

- Copying uses the typed `read-into!` and `write-array`, because jolt is removing their byte-index forms and the old call in `send-all` would raise on every response once that ships. The typed forms need jolt 0.8.22, so the floor goes up. (#56)
- `fill!` in http and websocket reads straight into their buffers instead of allocating a chunk and copying it. 256 KB POSTs gain 8-9%.

## [0.8.0] - 2026-10-15

### Changed

- The multipart parser is the jolt-lang/multipart library again instead of a vendored copy. `ring-chez.multipart.core` stays as a re-export of `multipart.core` so existing requires keep working. The `bytes`, `headers`, `errors` and `parser` sub-namespaces are gone. (#54)

## [0.7.15] - 2026-10-15

### Changed

- jolt-crypto is pinned to v0.2.0 and http-client to v0.1.4. (#52)

## [0.7.14] - 2026-10-14

### Added

- A streaming deflater in `ring-chez.zlib` (`deflater`, `deflate-chunk!`, `deflate-finish!`, `deflate-close!`): one gzip member over many writes, each chunk deflated with `Z_SYNC_FLUSH` so it decodes on arrival, with the window kept between chunks.
- `wrap-gzip` compresses core.async channel bodies (server-sent event streams) with it, on by default. `:stream? false` turns it off, and `:window-bits` and `:mem-level` size each stream's compressor. A client that goes away still closes the producer's channel.

## [0.7.13] - 2026-10-09

### Added

- `(close! session code)` and `(close! session code reason)` put a status code and a UTF-8 reason in the close frame, so a browser's `CloseEvent` reports them. Codes a peer may not receive and reasons over 123 bytes throw. The one-argument `close!` is unchanged.

## [0.7.12] - 2026-10-09

- A WebSocket session carries its upgrade request as `:request`, so a ws-handler can see the path, query and Host the connection came in on.

## [0.7.11] - 2026-10-01

- `:host` accepts IPv6 literals (`"::1"`, `"::"`) and hostnames. A name is resolved once at boot and every address it answers with is bound, so `"localhost"` serves both `::1` and `127.0.0.1` on one port. IPv6 listeners are v6-only.
- `:port 0` gives one port across all bound families; `stop-server` closes every listen socket.
- `:remote-addr` reads correctly for IPv6 peers.

## [0.7.10] - 2026-09-30

- `wrap-gzip` and static gzip now compress on Linux. jolt 0.8.9+ keeps its zlib under private names, so libz is now declared as an optional native; before, it only loaded when something else (e.g. http-client in the test suite) declared it, and apps got uncompressed responses.
- jolt-crypto bumped to v0.0.9 (now jolt-lang/crypto), which fixes the `(bytes, off, len)` overloads hashing a buffer's stale tail (jolt-lang/crypto#12) and the quadratic `MessageDigest.update`.
- Test dep http-client bumped to v0.0.15.

## [0.7.9] - 2026-09-27

- The threads strategy keeps keep-alive connections open unless a connection is actually waiting for a worker. It used to close them whenever any new connection was mid-handoff, even with idle workers, and one queued connection closed every busy one; under `ab -k -c 100` that turned 25-40% of keep-alive requests into reconnects.
- `benchmark/run.sh` waits for TIME_WAIT entries to drain before each cell and reports max latency and the keep-alive count. Re-measured results are in benchmark/README.md.

## [0.7.8] - 2026-09-24

- The listening socket and every accepted connection are marked close-on-exec, so a process the application forks no longer keeps the port bound after the server stops.
- `:port 0` binds a free port the kernel picks; the handle's `:port` says which.

## [0.7.7] - 2026-09-21

### Fixed

- Every once-only claim goes through a strong compare-and-set. jolt's `compare-and-set!` could answer false with the atom unchanged on AArch64 when the core's exclusive monitor was cleared under it, and the worker read that as "stop-server owns this connection" and walked away. About one accept in 1400 under `ab` was lost that way, on both strategies and never on x86. `ring-chez.cas/cas!` believes a false only once the value has been seen to be something else, until a jolt release carries the fix (jolt-lang/jolt#1072).
- The sweeper's claimed-silent arm shuts the connection down instead of closing it, so a late owner can't end up serving a live connection that belongs to somebody else.
- A connection the sweeper reaps is answered with a 503 and `Connection: close`, and the unserved deadline is 500ms instead of 5 seconds, so a client retries at once instead of waiting.

## [0.7.6] - 2026-09-21

### Fixed

- A connection lost in the accept handoff is no longer silent and no longer leaks. The sweeper now runs on both strategies, takes the claim itself past a claim deadline, releases the fd and reports an `:unclaimed` server fault. A connection queued behind a busy pool is never reaped.
- The `pending` accept-pressure count is decremented once per connection, so a lost connection no longer leaves keep-alive declined on every response for the life of the server.
- A connection is registered before `poller/nonblock!` runs, so a throw from it can be closed.
- The sweeper reclaims the fd before it reports losing it, so a report that fails can't cost the fd.

### Changed

- `benchmark/run.sh` diagnoses an `ab` failure instead of only printing it, and the probes under `benchmark/probes/` take their settings from the environment.

## [0.7.5] - 2026-09-20

### Fixed

- A server-level throw no longer wedges the server silently. One connection's fault in the accept loop used to end accepting for the life of the process, and a fault in `conn-release!` took its worker with it, so the pool shrank until requests timed out. `serve!` now runs under a guard, a worker that leaves is replaced, and the fibers teardown and deadline sweeper are guarded the same way.
- These faults are counted in `server-stats` (`:faults` and `:last-fault`) and the first twenty are printed to stderr.

### Changed

- `benchmark/run.sh` starts on Linux, and tells a client running out of ports from a stalled server.

## [0.7.4] - 2026-09-15

### Fixed

- `stop-server` ends the listener in place and waits for the acceptor before it frees the fd. Before, an acceptor that hadn't yet re-entered `accept()` could call it on a freed fd number that the next `run-server` had already taken, win that listener's first connection and close it unread, so the client got EOF with no header.

## [0.7.3] - 2026-09-05

### Fixed

- A client that leaves while a streaming response is quiet is noticed. A channel body used to learn its client was gone only by failing to write, so an idle SSE stream left the connection in CLOSE-WAIT and the worker parked for the life of the process. `stream-body` now waits for the next chunk with a bounded take and checks the peer once a second with the new `socket/peer-gone?`, which doesn't consume a pipelined request. See RFC-0015.

### Changed

- jolt-crypto is bumped to its head, which carries the `:jolt/provides` declaration that lets jolt main resolve the crypto classes from a dependency.

## [0.7.2] - 2026-09-01

### Changed

- Every `jolt.ffi/write` call passes the value before the offset, as jolt 0.8.0 requires. `deps.edn` declares `:jolt/min-version "0.8.0"`, which a jolt from 0.8.0 on refuses to run below. An older jolt ignores the key and would write to the wrong place without saying so.
- jolt-crypto and http-client are pinned past their own `ffi/write` migration.

## [0.7.1] - 2026-08-22

One fix over v0.7.0.

### The handler a deadline abandons is now interrupted, not just left behind

`run-timed!` used to give up on the channel and leave the handler thread spinning forever. It now arms jolt's cooperative interrupt (`jolt.host/make-interrupt` + `run-interruptible`) and fires `interrupt!` past the deadline: a compute-stuck handler unwinds at its next reduction — finally blocks run, a catch-all can't swallow the continuation escape — and the thread ends. One blocked in a foreign call or a wait still holds its thread until that call returns; the README states the edge. Both strategies (`:threads` and `:fibers`).

Measured: arming the interrupt adds nothing over the existing handoff (deadline-on 8434/7853 rps new vs 8045/7526 old at c=10/100, within drift). Also pins jolt#693's fix to the 0.7.20 release in the static-files note.

Test: `/spin` compute-hang route; 503 + its finally observed run.

## [0.7.0] - 2026-08-22

### Changed

- The multipart parser moves into the repo as `ring-chez.multipart.*`. It stays Apache-2.0 as a port of defnull/multipart, with `LICENSE-multipart` beside the EPL `LICENSE`.

## [0.6.0] - 2026-08-22

Second Igropyr adoption wave: uploads, gzip, static files, and a connection
lifecycle that stops handing fd numbers away while they are still in use.

### Middleware

Four new namespaces, all Ring-shaped, all opt-in:

- `ring-chez.middleware.multipart` — `wrap-multipart-params` over
  jolt-lang/multipart. Ring's own is written against Apache
  commons-fileupload and cannot load under jolt, so a Ring stack here had no
  way to accept an upload at all.
- `ring-chez.middleware.gzip` — `wrap-gzip`, q-value aware, with a size floor
  and a content-type allowlist. zlib through `jolt.ffi`, resolving process
  symbols before `load-library` so a second zlib cannot be picked up.
- `ring-chez.middleware.static` — `wrap-static`, a stat-windowed cache, ETag
  revalidation, and path containment that resolves symlinks (`toRealPath`,
  because `getCanonicalPath` only absolutizes through jolt 0.7.19).
- `ring-chez.middleware.proxy` — `wrap-forwarded-remote-addr`, counting hops
  from the right so a spoofed `X-Forwarded-For` cannot choose its own address.

### Server

- `:handler-timeout-ms` bounds how long one handler may take. Default 0, off:
  the README says what turning it on costs, because the threads strategy pays
  a per-request thread handoff for it.
- `:reuse-port` binds with `SO_REUSEPORT`.
- `ring-chez.fault` is a ready-made `:on-failure` hook, answering a small JSON
  envelope on a connection that stays keep-alive-usable.
- `stop-server` closes live connections on both strategies. A keep-alive
  connection opened before the stop used to keep being served on `:threads`
  until the peer left or the idle timeout fired.

### Fixes

- **A connection's fd is released only by its owner.** Teardown closed the fd
  and then called `poller/forget!`, which resumes the fiber parked on it — so
  the retry `recv` could land on a number the kernel had already handed to
  another socket, reading a live connection belonging to somebody else and
  answering it out of an already-stopped server's handler. 5 of 200 responses
  under stop/restart churn; 0 after. This was behind the intermittent test
  failures that had been filed as unexplained.
- **A connection accepted while `stop-server` swept** was registered after the
  sweep had passed and was never taken down: a stopped server went on serving
  it, and its fd leaked.
- **A poller registration left behind** by a fiber that re-parked after
  teardown, which is what the existing stress gate had been catching.

Design notes in RFC-0007 through RFC-0014.

## [0.5.0] - 2026-08-21

An audit against Igropyr turned up 17 defects and ~13 gaps; this is all of it,
delivered as six rounds (#14-#19) plus two fixes found while cutting the tag
(#20, #21). The server can now be deployed somewhere other than loopback,
speaks the parts of HTTP/1.1 it used to refuse, and no longer trusts what a
handler or a peer tells it about framing.

Breaking:
- ws/recv! returns a byte array for :binary (was a seq of ints); send-binary!
  takes either.
- :max-header-bytes defaults to 8192, so a head larger than that gets 431. It
  used to ride the 1 MiB request cap. Raise it if you carry large cookies.
- :uri is normalized: // collapses, . and .. resolve. The target as it arrived
  is available as :ring-chez/raw-uri.
- Content-Length always counts the octets actually written, never a handler's
  own declaration. A correct declaration agrees with the count.
- An InputStream body that does not end within 64 KiB is sent chunked rather
  than buffered and framed by Content-Length.

Fixed:
- SO_RCVTIMEO/SO_SNDTIMEO wrote milliseconds into tv_usec, which is
  microseconds, so every timeout lost its sub-second part. ka 900 cut the
  connection in ~1ms; :write-timeout-ms 500 was a 500us send timeout. Only
  multiples of 1000 worked.
- The idle keep-alive read acted on poll's return count and never checked
  revents, so any wake led to a blocking recv that pinned the worker for the
  whole keep-alive timeout while queued connections starved. events was also
  written a byte short, leaving the POLLOUT bits to whatever the allocator
  handed over. EINTR was reported as the peer going away.
- The fibers sweeper armed one deadline per request and nothing refreshed it,
  so any handler slower than the keep-alive timeout had its connection closed
  under it and any stream outliving it was cut mid-body.
- Response header values were emitted verbatim, so CRLF in one injected whole
  headers into the response.
- ws/send! threw on payloads of 64 KiB or more: encode-frame had no 64-bit
  length form. Frames arriving in the same segment as the handshake were
  dropped. Fragmented messages read as a peer close. Unmasked client frames
  were accepted. Declared frame lengths were buffered without limit, one boxed
  Long per wire byte.
- accept() retried immediately on any error, so EMFILE burned a core.
- send-all sized its native buffer to the whole payload, 4x the character count
  for a string, and leaked it on a throw.
- HTTP/1.0 "Connection: keep-alive, close" read as keep-alive. Duplicate
  request headers collapsed to the last value. HEAD responses carried no
  Content-Length at all.

Added:
- :host, so the server binds something other than 127.0.0.1 (still the
  default). :remote-addr is the peer accept() reported and :server-name the
  Host header, both of which were string literals.
- Transfer-Encoding: chunked request bodies, with trailers validated and
  dropped, and Expect: 100-continue.
- Strict head parsing: bare LF, stray CR, obs-fold, non-token header names,
  Content-Length with Transfer-Encoding, and chunked on HTTP/1.0 all get 400.
- :request-timeout-ms, bounding how long one request may take to arrive
  however steadily it dribbles (the idle timeout only bounds the gap between
  segments). :max-header-bytes.
- File bodies streamed from disk, framed by the length on disk.
- server-stats, swap-handler!, swap-ws-handler!, and a bounded drain in
  stop-server.
- Full RFC 6455 handshake validation, close codes (1002/1007/1009), strict
  UTF-8 on text frames, and frame/message/fragment caps.

Suite: 386 checks, from 254.

## [0.4.0] - 2026-08-21

Request framing is now octet-accurate and bodies are binary-faithful in both
directions.

Fixes #11: read-request accumulated socket data as a decoded string and
compared its CHARACTER count against Content-Length, so any request with a
multibyte body appeared short. The adapter waited out its receive timeout,
answered a bare 400, and never called the handler. Accumulation is raw bytes
now; only the head is decoded.

Breaking:
- :body is a java.io.InputStream over the request's own octets (was a
StringReader over a UTF-8 decode). slurp still returns the same string for
text; binary uploads now arrive intact.
- A Content-Length that is not a single non-negative integer gets 400, and
Transfer-Encoding gets 501, instead of being framed by guesswork.
- A request whose declared size exceeds :max-request-bytes gets 413 even when
it all arrived in one read.

Also: response bodies accept byte arrays, InputStreams, and Files and are
served as their own octets; channel bodies may yield byte arrays. Receiving a
large upload is linear rather than quadratic (8 MB: 8191ms -> 832ms).

## [0.3.1] - 2026-08-19

Move the bench namespace out of src into test/ — it's a benchmarking harness, not app code. The :bench alias picks up test/ via :extra-paths, so `jolt -M:bench` is unchanged.

## [0.3.0] - 2026-08-15

Error-handling layer, namespace split, and two fixes found running the ring-app example.

- new run-server options: :on-failure (one shot at a response when a handler throws or returns nil), :ws-guard (gate websocket upgrades), :write-timeout-ms (bounds blocking sends to slow peers; threads strategy)
- all options validated at boot with {:key :given :expected} in ex-data; FFI boot failures carry :syscall/:errno/:strerror
- bind() on a taken port now reads as plain English (port 8080 is already in use — stop it or pass a different :port) with :errno-name EADDRINUSE in ex-data
- fix: string Content-Length headers (ring-defaults and most middleware set them) were suppressed without numeric framing, leaving keep-alive responses with no body terminator — clients hung until timeout; header values are now parsed and honored
- adapter.clj split into ring-chez.socket (FFI bindings, sockopts, errno) and ring-chez.http (request/response codec, send paths); public API unchanged (run-server/stop-server)
- suite at 220 checks

## [0.2.0] - 2026-08-15

Fixes the threads-strategy keepalive stall at high concurrency (ab -k -c 100 starved the backlog once workers were pinned by idle keepalive conns).

- workers decline keep-alive under accept pressure (never mid-pipelined-batch); pressure measured at claim time
- idle first reads poll in 250ms slices; idle conns retired only after a 2s grace, so clients mid-reuse never race a reset
- workers exception-guarded; shutdown() before close() everywhere
- new regression tests (worker survival, keepalive fairness, pipelined-under-pressure); suite at 107 checks
- benchmark harness + undertow reference + findings under benchmark/

## [0.1.0] - 2026-07-17

### Fixed

- A duplicate, conflicting Content-Length header is no longer sent. `response->string` always appended a Content-Length counted in characters, so when middleware such as ring-defaults' `wrap-content-length` had already set one, any non-ASCII byte made the two diverge, and Firefox rejected the response as a "Corrupted Content Error". An upstream Content-Length is honored now, and the UTF-8 octet count is used only when none is set.

## [0.0.1] - 2026-06-25

First tagged release. Reference as a jolt git dependency via deps.edn with :git/url and this commit's SHA.
