# RFC-0018: `force-stop!`, a bounded stop, and one teardown shared by every stop

- Status: Implemented
- Kind: new API, bug fix
- Builds on: RFC-0008 (stop-server closes connections), RFC-0014 (a conn's fd
  is released only by its owner), RFC-0017 (parked keep-alive conns)

## Summary

Add `(force-stop! server {:timeout-ms n})`. It stops the server without the
drain, within one time budget, and answers `:stopped` only once nothing of the
server is in service, or `:incomplete` when it cannot confirm that in time.

Making that answer true needed two fixes underneath it:

- `conn-down!` published `:down?` before it made the shutdown and `forget!`
  syscalls. An owner releasing in that gap read the flag as done, closed the
  fd, and the syscalls still to come landed on a number the kernel could
  already have handed to another socket. The whole transition is now one
  state per fd, and an owner's close waits for a shutdown in flight.
- `stop-server` was not safe to run twice, or beside another stop: both
  closed every listen fd and freed the TLS context. Every stop now shares one
  teardown, whose steps are each once-only per resource.

## Motivation

`stop-server` drains first and then waits for the poller and the acceptors.
A handler that never returns holds the drain for `:drain-timeout-ms`, and a
stop that throws or stalls before its teardown leaves the listen socket bound
and every connection served. The caller cannot finish the job: a server
handle exposes nothing it could safely close, and calling `stop-server` again
either repeats the cleanup (closing a listen fd twice closes whatever socket
the kernel gave that number to in between) or waits in the same place.

A process that has to exit — a daemon whose database must close after its
sockets — needs a stop that is bounded and truthful: bounded, so a stuck
handler cannot hold it; truthful, so it does not report the port free while
an acceptor may still call `accept()` on the number.

## Design

### One state per fd

```
:open -> :downing -> :down -> :closing -> :released
:open -> :releasing -> :closing -> :released        (the owner shuts it itself)
                                  \-> :failed        (the close failed)
:open -> :releasing -> :closing-unshut -> :released (the owner's shutdown failed)
                                       \-> :failed-unshut (and so did its close)
```

- `fd-down!` (anyone who is not the owner) acts only from `:open`, and runs
  shutdown, `forget!` and, for the sweeper's claimed-silent arm, its 503 inside
  `:downing`. A throw puts the state back to `:open`.
- `fd-release!` (the owner) waits while the state is `:downing`, shuts the fd
  down itself when nobody has, and closes it once. A second owner-side call
  (the parked set and a stop can both reach a re-adopted conn) does nothing.
- The section never spans a handler, a drain or a send that can block. The
  503 is sent with the socket non-blocking: a zero-timeout POLLOUT reserves no
  room, and an owner that resumes after the poll can fill the buffer first.
  The wait is a 1 ms sleep per round, which parks a fiber rather than holding
  its carrier.
- The syscalls are checked. Jolt's socket bindings answer `[result error]`
  rather than throw, so an unchecked failure passed for a socket taken down.
  A non-owner's failed shutdown is thrown, which puts the state back to
  `:open` for a later stop to retry. The owner's own shutdown before its close
  is best-effort: the close ends the socket either way, and an owner that gave
  up would strand the number, since nobody else may close it. But a conn whose
  owner shutdown failed is not out of service until its close succeeds
  (`:closing-unshut`), and when that close fails too the socket may still be
  open (`:failed-unshut`). A failed close leaves `:failed` or `:failed-unshut`,
  which a listen fd does not count as released. ENOTCONN from shutdown (a peer
  that reset, a listener on macOS or Windows) is not a failure: nothing is
  left to end. A conn the acceptor closes itself — one taken after the stop,
  or one whose peer address cannot be read — and then fails to close is
  counted in the stop's `:strays`.

Connections (`:fd` on the entry, replacing `:down?` and `:released?`) and
listen fds use the same two functions.

### The listen fd belongs to its acceptor

An acceptor frees its listen fd as it leaves, once a stop has been asked for:
it marks itself gone, then reads whether a stop was asked for, the opposite
order to the stop. A stop releases the fd of an acceptor that left before it.
No stop waits for an acceptor in order to close its number, and no number is
freed while its acceptor can still use it.

### The fibers acceptor holds a claim across `nonblock!`

The fibers acceptor registers a conn, then calls `poller/nonblock!` on it,
then spawns its fiber. A stop releases every registered conn that nobody
owns, so without a claim it could free the number between the register and
the `fcntl`. The acceptor now claims the conn for that syscall and gives the
claim back before the spawn, then reads `running?` again, the opposite order
to a stop's: a stop that came while the claim was held passed the conn over,
so the acceptor releases it rather than hand it to a spawn that may never run
once the sweeper has stopped; a stop that comes later finds it unowned and
claims it, if the fiber has not. The sweeper's unclaimed arm sees the same
unowned conn as before.

### One teardown

`request-teardown!` clears `running?` and records that a stop was asked for.
`teardown-pass!` then runs every step: stop the sweeper; close the work
channel and take the puts still parked on it (core.async keeps a put pending
across `close!`, so with every worker busy the acceptor would never leave its
`>!!`); shut every listen fd and every conn down; release the conns nobody
claimed; wake the parked-conn poller; release the listen fds whose acceptor
has left; free the TLS context. Passes may overlap and repeat. A throw in a
step is reported as a `:stop` fault and the pass goes on. Last, the pass waits
out any conn that another caller was still shutting down when the sweep
passed it (`await-down!`), so no pass ends with a conn it saw in service.

The TLS context is freed once, and only when the server is stopped and its
live set is empty: a conn claimed but not yet in its handshake still calls
`SSL_new` on the context. A watch on the live set frees it when the last
connection is released.

### `stop-server`

Unchanged arities, drain and return value. Its drain also ends when
`force-stop!` is called. After the drain it runs a pass — which returns only
once every conn it found is shut down, one that another stop was in the
middle of shutting included — and waits for the poller and the acceptors as
before. It throws the first fault the pass met, or, when another thread met
it, a `:ring-chez/teardown` ex-info for a listen fd or a conn whose close
failed (`:failed` or `:failed-unshut`), or a stray conn that could not be
closed. It also waits, within the same bound as for the acceptors, for a
listen fd that another stop is closing, after a failed shutdown included.

### `force-stop!`

Validates `:timeout-ms` (a nonnegative integer, default 5000), sets a deadline on the
monotonic clock, marks a force (which ends any drain in progress), asks for
teardown, starts a pass on its own thread, and polls `stopped?` until it holds
or the deadline passes. `stopped?` reads the fd states, which only the code
that made the syscall sets after the syscall returns:

- every listen fd is `:released`, so its port can be bound again and its
  acceptor has left;
- no stray conn failed to close;
- every registered conn is `:down`, `:closing`, `:released` or `:failed`.

An owner may still be unwinding; its socket no longer reaches the peer.
`:stopped` needs a check that ends inside the budget, and no check runs past
it: a look that wakes after the deadline does not scan, and a scan of the
live set that reaches the deadline stops there. `0` starts the teardown and
answers after its one whole check. `:incomplete` cancels nothing.

## Alternatives

- **A lock per entry around shutdown and close.** Correct, but a stop that
  waits on a lock held by a descheduled thread is not bounded. The state
  lets the bounded caller look and move on; only owners wait.
- **The non-owner closes for an owner that finds the shutdown in flight.**
  Avoids the owner's wait, but breaks the rule that only the owner frees the
  number, which RFC-0014 rests on.
- **A timeout around a second `stop-server`.** Tears nothing down: the second
  call waits where the first one does.

## Drawbacks

- An owner can wait a few microseconds for another caller's shutdown.
- `:connections` can stay above zero after `:stopped` while owners unwind,
  as it already could after `stop-server`.
- A TLS context is held until the last connection is released; a handler
  that never returns keeps it.

## Test plan

- `:threads`, `:fibers`, and `:fibers` with `:handler-on-fiber true`: a
  handler parked on a channel, a graceful stop held in its drain or thrown
  out before its teardown. `force-stop!` answers `:stopped` within its budget
  without the handler returning; both clients read EOF at once (the held one
  while its handler still runs) and get no answer; the port binds again.
- A stop held inside one conn's shutdown (inside `fd-down!`'s section, so
  always a non-owner), with the conn's owner releasing meanwhile: a worker, a
  parked conn's poller, an unclaimed conn, a conn the poller was handing back
  when the work channel closed, an on-fiber handler, an unspawned fiber. The
  owner's release is seen to start; no close before the shutdown returns,
  `:incomplete` while it is held, `:stopped` after, the conn and each listen
  fd closed once, nothing on the conn's number after its close, and a new
  server on the port serves. The pre-change rule fails these checks.
- An acceptor held inside `accept()`: `:incomplete` at a 400 ms deadline, and
  `:stopped` on a later call once it can leave.
- The budget: refused when negative, nil or fractional; 5000 when not given; `0` answers at
  once and the teardown it started finishes without another call.
- TLS, both strategies: a graceful stop and `force-stop!` together, then
  both again, free the context once.
- A shutdown or a listener close that answers an error: `:incomplete` and a
  `:stop` fault, then `:stopped` once the syscall works again.
- A completion seen only after the deadline answers `:incomplete`.
- `stop-server` beside a force whose shutdown of a served conn is held does
  not return until that shutdown has.
- The fibers acceptor held in `nonblock!` while a stop passes its conn over
  releases the conn itself and spawns no fiber.
- The 503 over a full send buffer that poll called writable returns at once.
