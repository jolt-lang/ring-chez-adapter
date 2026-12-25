(ns ring-chez.adapter
  "A Ring adapter for jolt: a minimal HTTP/1.1 server over BSD sockets, bound
   directly through jolt.ffi (no jolt built-in, no JVM). Synchronous Ring 1.x
   handlers. Binds loopback by default; :host picks the interface.

       (require '[ring-chez.adapter :as adapter])
       (def server (adapter/run-server my-handler {:port 3000}))
       ;; ... later ...
       (adapter/stop-server server)            ; drain, then stop
       (adapter/force-stop! server {:timeout-ms 2000}) ; or stop now, bounded"
  (:require [clojure.string :as str]
            [clojure.core.async :as async]
            [ring-chez.socket :as socket]
            [ring-chez.http :as http]
            [ring-chez.websocket :as ws]
            [ring-chez.cas :refer [cas!]]
            [jolt.io-poller :as poller]
            [jolt.socket.native :as native]
            [jolt.ffi :as ffi]))

;; --- fiber strategy io: jolt.io-poller ---------------------------------------
;; Accepted fds are set non-blocking (poller/nonblock!); reads and writes are
;; raw nonblocking syscalls that park the connection's fiber on
;; jolt.io-poller — kqueue/epoll with persistent, kernel-held registrations, or
;; WSAPoll on Windows
;; (the old hand-rolled loop rebuilt its pollfd set from scratch on every
;; wake). The poller is process-global and never stops, so every teardown path
;; must forget! the fd: that keeps the poller table bounded, drops stale
;; readiness tombstones before the kernel reuses the fd number, and wakes a
;; fiber still parked on the fd. Order matters, and it is shutdown -> forget!
;; -> close: the woken recv sees EOF and stops, and the close that frees the
;; fd NUMBER happens last, in the fiber that owns it, once nobody else can
;; syscall on it. See conn-down!.

;; --- server-level faults ----------------------------------------------------
(def ^:private fault-report-limit
  "How many server-level faults reach stderr before it goes quiet. The count in
  server-stats keeps rising either way; what has to be seen is the FIRST one,
  and a fault that repeats per connection must not become the load itself."
  20)

(defn- make-fault!
  "Record and report a fault that is the SERVER's rather than a request's:
  something thrown where no response can carry it and no caller is left to
  catch it — the accept loop, a worker's take/claim/release, a fiber's
  teardown — or, for :unclaimed and :claimed-silent, a connection the accept
  handoff lost or a worker took and never served, where nothing was thrown at
  all and the silence was the whole failure.
  :on-failure is not the hook for these, because it answers a REQUEST and
  there is no request here.

  Every one of them used to be silent, and silence is what made them
  expensive: a throw in the acceptor ended accepting, a throw in a worker's
  release ended that worker, and the future or thread holding the throwable
  was never looked at, so a server that had stopped serving was
  indistinguishable from one that was merely busy. stderr gets the first few
  and server-stats gets the count and the last one."
  [stats]
  (fn [kind t]
    (let [n (swap! (:faults stats) inc)]
      (reset! (:last-fault stats)
              {:kind kind :error (str t) :at (System/currentTimeMillis)})
      (when (<= n fault-report-limit)
        (binding [*out* *err*]
          (println (str "ring-chez: " (name kind) " fault: " t
                        (when (= n fault-report-limit)
                          " — further faults are counted in server-stats, not printed"))))))))

;; --- one fd, one owner, one close ---------------------------------------------
;; Two kinds of caller end a socket. Its OWNER — the worker or fiber serving a
;; connection, the parked set holding one, the stop that claimed one nobody
;; else did, the acceptor that is done with its listen fd — is the only one
;; that frees the fd NUMBER. Everybody else (the sweeper, a stop) may only shut
;; it down: shutdown(2) ends the socket for the peer and for whoever holds it,
;; and keeps the number allocated, so nobody's syscall can land on a socket
;; the kernel has handed to someone else (see conn-down!).
;;
;; A flag published BEFORE the shutdown does not keep the two apart. :down? used
;; to be set first and the syscall made after it, so an owner releasing in that
;; gap read the flag as "already shut down" and closed — and the shutdown and
;; forget! still to come then landed on a number that could already be another
;; socket's. So the whole transition is one state, and an owner's close waits
;; out a shutdown that another caller has begun:
;;
;;   :open            nobody has ended it
;;   :downing         a non-owner is inside its shutdown section right now
;;   :down            shut down; the number is still allocated
;;   :releasing       the owner is inside its own shutdown
;;   :closing         shut down; the owner is inside close
;;   :closing-unshut  the owner's shutdown failed; it is inside close
;;   :released        the owner's close ran; nobody touches the number again
;;   :failed          the owner's close threw; nobody touches the number again
;;   :failed-unshut   both the owner's shutdown and its close threw: the
;;                    socket may still be open
;;
;; A non-owner acts only from :open, so it never starts once the owner has.
;; The owner waits only while a non-owner's section runs — a shutdown, a
;; forget!, and for the sweeper a 503 it sends only when poll says it fits —
;; never across a handler, a drain or a send that can block.

(def ^:private out-of-service
  "The fd states in which the socket is known to be shut down."
  #{:down :closing :released :failed})

(defn- teardown-fault [syscall fd e]
  (ex-info (str syscall " failed: " (native/error-message e))
           {:type :ring-chez/teardown :syscall syscall :fd fd :errno e}))

(defn- shutdown-fd!
  "shutdown(SHUT_RDWR), checked. The bindings answer [result error] instead of
  throwing, so an unchecked failure would pass for a socket taken down.
  ENOTCONN is not a failure here: the socket is already not connected — a
  peer that reset, or a listener on macOS and Windows — and nothing is left
  to end."
  [fd]
  (let [[rc e] (native/c-shutdown fd native/shut-rdwr)]
    (when (and (neg? rc) (not= e native/enotconn))
      (throw (teardown-fault "shutdown" fd e)))))

(defn- close-fd!
  "close(2), checked: after a failure the number's fate is unknown, which
  fd-release! records as :failed rather than :released."
  [fd]
  (let [[rc e] (native/c-close fd)]
    (when (neg? rc) (throw (teardown-fault "close" fd e)))))

(defn- fd-down!
  "Shut fd down as a non-owner, once, without freeing its number. Only from
  :open, and inside :downing, so the owner cannot close the number under the
  syscalls. before! (an answer the peer should get first) and after! (the
  poller forget!) run inside the same section. A throw — a failed shutdown
  included — puts the state back to :open, since the socket is not known to
  be down, and is rethrown for the caller to report; a later stop can try
  again. True when this call did it."
  [state fd before! after!]
  (when (cas! state :open :downing)
    (try (when before! (before!))
         (shutdown-fd! fd)
         (when after! (after!))
         (catch Throwable t (reset! state :open) (throw t)))
    (reset! state :down)
    true))

(defn- fd-release!
  "Free fd's number as its owner, once. Waits while a non-owner is :downing,
  runs down! (the owner's own shutdown) when nobody has shut it down yet, then
  close!. A second owner-side call — the parked set and a stop can both reach
  a re-adopted conn — finds the release begun and does nothing. True when
  this call closed it.

  The owner's own shutdown is best-effort: the close that follows ends the
  socket whether it worked or not, and an owner that gave up on a failed
  shutdown would strand the number — it holds the claim, so nobody else may
  close it. But a failed one is not out of service until the close succeeds
  (:closing-unshut), and when the close fails too the socket may still be
  open (:failed-unshut). Only the close is decisive: a throw from close!
  leaves :failed or :failed-unshut, because the number's fate is unknown, and
  is rethrown.

  The wait is a 1ms sleep per round, which parks a fiber rather than holding
  its carrier. A non-owner's section is a few syscalls long, so the first
  round almost always finds it done."
  [state down! close!]
  (loop []
    (let [s @state]
      (cond
        (identical? s :downing) (do (Thread/sleep 1) (recur))

        (or (identical? s :open) (identical? s :down))
        (if (cas! state s (if (identical? s :open) :releasing :closing))
          (do (when (identical? s :open)
                (reset! state (try (down!) :closing (catch Throwable _ :closing-unshut))))
              (try (close!)
                   (reset! state :released)
                   true
                   (catch Throwable t
                     (reset! state (if (identical? @state :closing-unshut) :failed-unshut :failed))
                     (throw t))))
          (recur))

        :else false))))

;; --- the accept loop --------------------------------------------------------
;; Clean shutdown: a stop ends the acceptor, and the acceptor's own exit frees
;; the listen fd's number (acceptor-exited!). The listen fd is non-blocking and
;; the acceptor waits for it in poll slices, so it sees `running?` go false
;; within one slice on every platform, without anything having to wake a
;; blocked accept(). serve-loop never closes the listen fd itself: the number
;; is freed only once this thread has provably stopped using it, under the
;; same rule conn-down! applies to a connection.

(def ^:private accept-poll-ms
  "The longest the acceptor waits in one poll before it looks at running?
  again, and so the longest a stop waits for it. A connection does not
  wait for the slice: poll answers as soon as one is queued."
  50)

(defn- listener-down!
  "Shut a listen fd down as a non-owner: on Linux this wakes its acceptor's
  poll at once and stops new connections queueing; macOS and Windows answer
  ENOTCONN and the acceptor leaves at the end of its slice."
  [l]
  (fd-down! (:state l) (:fd l) nil nil))

(defn- listener-release!
  "Free a listen fd's number, once, and only after its acceptor has left — an
  acceptor still in its loop may yet call accept() on the number, and on a
  number the kernel has reused that takes the next server's connection.
  Called by the acceptor on its way out when a stop has been asked for, and by
  every stop for an acceptor that left before it; whoever comes first closes."
  [l]
  (when @(:exited? l)
    (fd-release! (:state l)
                 #(shutdown-fd! (:fd l))
                 #(close-fd! (:fd l)))))

(defn- acceptor-exited!
  "The acceptor's last act: it marks itself gone, THEN reads whether a stop
  was asked for — the opposite order to request-teardown!, so whichever of the
  two looks second sees the other. A listener whose acceptor leaves is
  therefore always released, and never before it leaves."
  [stop l fault!]
  (reset! (:exited? l) true)
  (when @(:requested? stop)
    (try (listener-release! l)
         (catch Throwable t (fault! :stop t)))))

(defn- close-stray!
  "Close a conn the acceptor will not hand on — one taken after the server
  stopped, or one whose peer address cannot be read — which nobody else will
  ever know about. Checked: after a failed close the socket may still be
  open, so the failure is counted in the stop's :strays — which keeps
  stopped? false — and reported."
  [stop conn fault!]
  (try (close-fd! conn)
       (catch Throwable t
         (swap! (:strays stop) inc)
         (fault! :stop t))))

(defn- serve-loop
  "Accept forever, handing each connection and its peer address to serve!.
  accept() fills the sockaddr, which is where :remote-addr comes from — it
  used to be passed ffi/null and the Ring field was a hardcoded literal.

  ONE CONNECTION'S FAULT IS NOT THE SERVER'S, and it used to be. A throw out
  of serve! unwound this loop, the finally freed the sockaddr, and accepting
  ended for the life of the process — silently, because the loop runs in a
  future nothing derefs until stop-server. What that looks like from outside
  is exactly a server under load: the port is still held, server-stats still
  answers, in-flight requests still finish, and every connection after it sits
  in the listen backlog, where it costs the process no fd and shows up in no
  count. Measured with one injected throw: the next request, and every request
  after it, timed out, and the only report of it came out of stop-server as an
  ExecutionException. So serve! runs under a guard, and a loop that ends while
  the server is running says so.

  The listen fd in l is this loop's until it returns, and its number is freed
  on the way out (acceptor-exited!) or by a stop once the loop has left."
  [l stop running? serve! fault!]
  (let [listen-fd (:fd l)
        [sa salen] (native/alloc-sockaddr)]
    (try
      (loop [backoff 0]
        (ffi/write salen :int native/sockaddr-storage-size 0)
        (let [[conn e] (if @running? (native/c-accept listen-fd sa salen) [-1 0])]
          (cond
            ;; nothing queued: wait for a connection, or for the slice to end
            ;; so running? is looked at again. A poll that fails says so
            ;; through the accept after it.
            (and (neg? conn) (native/eagain? e))
            (do (native/poll-one listen-fd native/pollin accept-poll-ms)
                (recur 0))
            (and (neg? conn) (native/eintr? e)) (recur backoff)
            ;; already stopped: nobody downstream will ever see this fd, so
            ;; close it here or it leaks. This is only an early-out — the
            ;; check that actually closes the race is inside serve!, which
            ;; registers the conn BEFORE reading running? (see run-server).
            (not @running?) (when-not (neg? conn) (close-stray! stop conn fault!))
            ;; a failing accept that is retried immediately burns a core:
            ;; EMFILE persists until an fd is released, and nothing here
            ;; releases one. Back off, capped, and reset on the next success.
            (neg? conn) (when @running?
                          (when (pos? backoff) (Thread/sleep backoff))
                          (recur (min 100 (if (zero? backoff) 1 (* 2 backoff)))))
            :else
            (let [;; a child the application forks must not inherit the client's
                  ;; connection (native/close-on-exec!); best effort — a conn
                  ;; that could not be marked is still served
                  _ (try (native/close-on-exec! conn) (catch Throwable _ nil))
                  ;; serve! is handed a blocking fd, as it was when the
                  ;; listener blocked: macOS and Windows hand an accepted
                  ;; socket the listener's non-blocking mode, Linux does not
                  ;; and pays nothing here. The fiber strategy makes it
                  ;; non-blocking again itself.
                  _ (when native/accept-inherits-nonblocking?
                      (native/set-blocking! conn true))
                  ;; read the peer BEFORE serve! is entered, so the two faults
                  ;; can be told apart. serve! owns the fd from its first
                  ;; instruction — both strategies guard their own body and
                  ;; release the conn on their fault path — so a throw out of
                  ;; it must NOT be answered with a close here: that frees a
                  ;; NUMBER the kernel may already have handed to another
                  ;; socket, the one failure worse than the leak it would be
                  ;; fixing (see conn-down!). A throw from peer-ip is the
                  ;; other case, and there the fd is still nobody's.
                  peer (try (socket/peer-ip sa)
                            (catch Throwable t (fault! :peer-addr t) nil))]
              (if (nil? peer)
                (do (try (shutdown-fd! conn) (catch Throwable _ nil))
                    (close-stray! stop conn fault!))
                (try (serve! conn peer)
                     (catch Throwable t (fault! :accept t))))
              (recur 0)))))
      (catch Throwable t (fault! :acceptor t))
      (finally
        (try
          (when @running?
            (fault! :acceptor-exit
                    (ex-info "accept loop ended while the server was running"
                             {:type :ring-chez/acceptor-exit})))
          (ffi/free sa) (ffi/free salen)
          (finally (acceptor-exited! stop l fault!)))))))

;; Each worker parks on the work channel until a connection fd arrives, then
;; owns that connection: with keep-alive it serves requests until the client
;; goes away, sends Connection: close, or the idle recv timeout fires.
;; Blocking handler calls park the worker thread, so the pool size is the
;; concurrency bound.
(defn- upgrade-attempt?
  "True for a request that is trying to reach the websocket endpoint at all,
  well-formed or not. Anything naming websocket in Upgrade, or carrying either
  of the handshake headers, counts — so a broken handshake is answered as one
  (400) instead of quietly falling through to the Ring handler."
  [req]
  (or (= "websocket" (str/lower-case (get-in req [:headers "upgrade"] "")))
      (contains? (:headers req) "sec-websocket-key")
      (contains? (:headers req) "sec-websocket-version")))

(defn- upgrade-request?
  "True only for a complete RFC 6455 opening handshake (Igropyr
   websocket-key, http.sc:577): GET over HTTP/1.1, Upgrade: websocket, an
   `upgrade` token in Connection, version 13, and a Sec-WebSocket-Key that
   really is a base64 16-byte nonce. Checking only Upgrade and the presence
   of a key let malformed and downlevel handshakes through to a 101."
  [req]
  (and (= :get (:request-method req))
       (= "HTTP/1.1" (:protocol req))
       (= "websocket" (str/lower-case (get-in req [:headers "upgrade"] "")))
       (http/connection-token? req "upgrade")
       (= "13" (get-in req [:headers "sec-websocket-version"]))
       (ws/valid-client-key? (get-in req [:headers "sec-websocket-key"]))))

;; io: the per-strategy primitives. recv! reads from the socket (blocking on
;; worker threads; parking on the poller inside fibers), take! takes from a
;; channel body, send! writes to the socket (plain send-all on blocking
;; sockets, parking on writability inside fibers), run! executes a blocking
;; fn (the ws session) directly on the calling thread or on a parking-spawned
;; thread, and run-timed! runs the Ring handler under a deadline.

(def ^:private timed-out ::timeout)
(def ^:private interrupted ::interrupted)

;; The handler cannot be abandoned from its own stack, so a deadline means
;; running it elsewhere and giving up on the channel — which is why ms of 0
;; keeps the direct call rather than paying a handoff for a deadline nobody
;; asked for. The PORT decides, not the value: a handler that legitimately
;; returns nil delivers [nil ch], which is the nil-response path, not a
;; timeout (Igropyr stuck-ms; RFC-0009).
;;
;; Giving up on the channel is not the end of the stuck handler: the deadline
;; also fires jolt.host/interrupt! on the token this wrapper armed, and jolt's
;; timer-based cooperative interrupt unwinds the handler at its next reduction
;; — the escape is a continuation jump, so a catch-all inside the handler
;; cannot swallow it, while its finally blocks still run — and the thread
;; terminates instead of spinning forever. Cooperative has one edge: a handler
;; blocked inside a foreign call or a wait (an upstream socket read, a channel
;; take) only observes the interrupt when that call returns to Scheme, so a
;; thread can outlive its deadline by however long that blocking call takes.
(defn- run-interruptible*
  "Run f under jolt's cooperative interrupt; the deadline's interrupt! makes
  it answer ::interrupted (nobody reads that — the response already went out
  through the timeout path) instead of killing the thread's channel with a
  throw. f catches Throwable itself, so only the interrupt escapes it."
  [tok f]
  (try (jolt.host/run-interruptible tok f)
       (catch Exception e
         (if (:jolt/interrupted (ex-data e)) interrupted (throw e)))))
(defn- blocking-recv!
  "One recv on a blocking socket, retrying a signal.

  EINTR is not the peer going away, and read-request cannot tell the
  difference: at the start of a request a non-positive return is :closed —
  the connection is dropped with no response — and mid-request it is :bad, a
  400 on a request that was fine. fiber-recv! and send-window! have always
  retried it; these paths did not, and the paths should agree.

  Defensive, not load-bearing. Nothing in an ordinary run delivers a signal
  that runs a handler — every disposition but SIGINT/SIGQUIT is SIG_DFL and
  SIGPIPE is SIG_IGN — so this arm should never fire outside a program that
  installs its own handlers. It is not what was behind the intermittent
  failures; RFC-0014 is.

  EAGAIN is deliberately NOT retried: with SO_RCVTIMEO that is the idle
  timeout firing, which is exactly what read-request should read as a peer
  that stopped talking."
  [conn buf]
  (loop []
    (let [[n e] (native/c-recv conn buf socket/bufsize 0)]
      (if (and (neg? n) (native/eintr? e)) (recur) n))))

(def ^:private stream-idle-check-ms
  "How often a streaming response with nothing to send asks whether its client
  is still there. One poll(2) per idle stream per second — the cost of not
  holding a worker, an fd and an application's producer for a client that has
  been gone since the last chunk."
  1000)

(defn- blocking-take!
  "A channel take on a worker, asking gone? when the channel stays quiet."
  [ch conn gone?]
  (loop []
    (let [[v p] (async/alts!! [ch (async/timeout stream-idle-check-ms)])]
      (cond
        (= p ch)    v
        (gone? conn) http/peer-gone
        :else       (recur)))))

(def ^:private threads-io
  {:recv! blocking-recv!
   :write-raw! (fn [conn p n] (http/send-window! conn p n nil))
   :take-via! blocking-take!
   :take! (fn [ch conn] (blocking-take! ch conn socket/peer-gone?))
   :run!  (fn [f] (f))
   :run-timed! (fn [f ms]
                 (if (zero? ms)
                   (f)
                   (let [tok (jolt.host/make-interrupt)
                         ch (async/thread (run-interruptible* tok f))
                         [v p] (async/alts!! [ch (async/timeout ms)])]
                     (if (= p ch)
                       v
                       (do (jolt.host/interrupt! tok) timed-out)))))})

(defn- fiber-recv!
  "One recv for a fiber-held conn — the stdlib socket.io-call contract: EINTR
  retries, EAGAIN parks the CURRENT fiber on jolt.io-poller until readable,
  anything else is the syscall's answer. No waker go block and no per-read
  timeout race: deadlines are enforced by the connection sweeper, whose
  shutdown+forget! wakes this parked fiber and its retry recv answers 0 (EOF)
  → :closed.

  EOF, not EBADF, and the difference was a bug: teardown used to close() the
  fd here, so the retry could land on an fd NUMBER the kernel had already
  handed to another socket and read somebody else's connection. The fd stays
  allocated until this fiber is done with it — see conn-down!. (An earlier
  waker+alts! design leaked the same way from the other end: a waker that
  registered after close parked forever, and its stale poller entry
  misdirected a reused fd number's wakeups.)"
  [conn buf]
  (loop []
    (let [[n e] (native/c-recv conn buf socket/bufsize 0)]
      (cond
        (and (neg? n) (native/eintr? e)) (recur)
        (and (neg? n) (native/eagain? e)) (do (poller/wait-ready conn :read) (recur))
        :else n))))

(def ^:private no-deadline Long/MAX_VALUE)

(defn- parking-take!
  "A channel take on a fiber, asking gone? when the channel stays quiet."
  [ch conn gone?]
  (loop []
    (let [[v p] (async/alts! [ch (async/timeout stream-idle-check-ms)])]
      (cond
        (= p ch)     v
        (gone? conn) http/peer-gone
        :else        (recur)))))

(defn- fiber-io
  "Fiber-strategy io for one connection. Must only be used inside the owning
  fiber-backed go block (see fiber-serve): recv! parks the fiber on read
  readiness, send! parks on writability, and run! moves blocking work — the
  synchronous handler, the websocket session — onto a thread while the fiber
  parks.

  Deadlines are enforced by the sweeper, which only knows how to close an fd,
  so what the deadline MEANS has to be set here, around each park. It is armed
  for a read (the caller does that before read-request) and for a write park,
  and suspended otherwise — a fiber that is not waiting on the peer is not
  waiting on anything the peer can stall. Arming it once for the whole
  exchange, as this used to, reaped connections out from under a handler
  slower than :keep-alive-timeout-ms and cut streams that outlived it.

  jolt.io-poller has no timeout on wait-ready, so parking on writability is
  bounded the only way available: arm :write-timeout-ms before each park, and
  let the sweeper's close wake the fiber (the woken send answers negative,
  which send-all already reads as peer-gone). This is the fibers counterpart
  of SO_SNDTIMEO on the threads strategy — per park rather than per syscall,
  and 0 disables it there as here.

  on-fiber? runs the handler right here, with no thread and no park between it and
  the connection. Each handoff is a thread to wake and a carrier to wake again, and
  on a cheap handler that is about half of what a request costs."
  [conn deadline write-timeout-ms on-fiber?]
  (let [suspend! #(reset! deadline no-deadline)
        arm-write! (if (pos? write-timeout-ms)
                     #(reset! deadline (+ (System/currentTimeMillis) write-timeout-ms))
                     suspend!)]
    {:recv! (fn [_ buf] (fiber-recv! conn buf))
     :send! (fn [c s]
              (try (http/send-all c s (fn [] (arm-write!) (poller/wait-ready c :write)))
                   (finally (suspend!))))
     ;; octets at a pointer, for TLS, whose reads write too: the deadline a read
     ;; armed has to survive a write in the middle of it
     :write-raw! (fn [c p n]
                   (let [armed @deadline]
                     (try (http/send-window! c p n (fn [] (arm-write!) (poller/wait-ready c :write)))
                          (finally (reset! deadline armed)))))
     :take-via! parking-take!
     :take! (fn [ch c] (parking-take! ch c socket/peer-gone?))
     :run!  (fn [f] (async/<! (async/thread (f))))
     ;; the handler is already on a thread here, so the deadline is only an
     ;; alts! away — the fiber stops waiting, and the fd, the fiber and the
     ;; connection come back; the interrupt reclaims the handler's thread too
     :run-timed! (fn [f ms]
                   (if (zero? ms)
                     (if on-fiber? (f) (async/<! (async/thread (f))))
                     (let [tok (jolt.host/make-interrupt)
                           ch (async/thread (run-interruptible* tok f))
                           [v p] (async/alts! [ch (async/timeout ms)])]
                       (if (= p ch)
                         v
                         (do (jolt.host/interrupt! tok) timed-out)))))}))

(defn- idle-poll-recv!
  "First read of the next request on an idle keep-alive connection (threads
  strategy). Waits in poll(2) slices instead of parking a full keep-alive
  recv, so it can enforce the keep-alive deadline itself and, under accept
  pressure, retire the connection after a grace period of quiet — never
  instantly, or a client mid-reuse would race a reset. Returns the recv
  contract: n>0 data, 0 closed/retire.

  Only recv when poll says the socket is READABLE. Acting on poll's return
  count alone meant any wake led to a blocking recv, which on a socket with
  nothing to read blocks for the whole SO_RCVTIMEO — pinning the worker, and
  with it every connection queued behind it. A signal is likewise not the peer
  going away: EINTR polls again rather than reporting the connection closed."
  [conn buf ka-ms retire?]
  (let [pfds (native/alloc-pollfds 1)]
    (try
      (native/init-pollfd! pfds conn native/pollin)
      (let [start    (System/currentTimeMillis)
            deadline (+ start ka-ms)
            grace    (+ start 2000)]
        (loop []
          (let [[rc e] (native/c-poll pfds 1 250)
                now (System/currentTimeMillis)]
            (cond
              (and (pos? rc)
                   (pos? (bit-and (native/pollfd-revents pfds) native/poll-readable)))
              ;; poll said readable, but the recv that follows can still be
              ;; interrupted — and a signal here would retire a live
              ;; connection, since the caller reads non-positive as gone
              (blocking-recv! conn buf)

              (and (neg? rc) (native/eintr? e)) (recur)
              (neg? rc) 0
              (>= now deadline) 0
              (and (>= now grace) (retire?)) 0
              :else (recur)))))
      (finally (ffi/free pfds)))))

;; --- threads strategy: idle keep-alive conns parked without a worker ----------
;; (RFC-0017) A worker whose conn goes idle puts it here and returns to the pool;
;; one poller per server watches the set and hands a readable conn back to the
;; workers. Until this, a worker held its idle conn and watched only that one,
;; so the strategy served as many idle keep-alives as it had workers: with 2
;; workers and 6 idle conns, a request on 4 of the 6 read EOF (the conns the
;; workers were not sitting on were given up unread), and ab -k -c 100 against
;; the default pool of 10 read 1505 req/s where one worker per conn read 103k.
;;
;; The parked set OWNS the conns in it (RFC-0014: exactly one owner releases
;; an fd). The worker that parks keeps :owned? set and must not release; the
;; worker that later takes the conn off the channel re-adopts it. The poller
;; never closes a conn a worker owns, and a worker never closes a parked one.

(def ^:private park-poll-slice-ms
  "Longest one poll(2) over the parked set may block. Parks wake the poller
  through its wake socket, so this only bounds how late the poller notices
  running? going false when nothing wakes it."
  250)

(defn- make-parked
  "The parked set: entries keyed by conn fd, each with the ms at which its
  keep-alive expires, plus the poller's wake socket.

  The wake socket is a loopback pair whose read end sits at index 0 of every
  poll. A park writes one byte to it, so the poller re-reads the set at once
  rather than at the end of its slice: without it a conn parked while the
  poller was in poll(2) was not watched until the slice ran out, and a client
  that answered quickly waited up to 250ms for every request after its first.
  :wake-pending coalesces the writes — one byte per poller round, not one per
  park."
  []
  (let [[r w] (native/loopback-pair)]
    (native/set-blocking! r false)
    {:entries      (atom {})               ; fd -> {:entry e :deadline ms}
     :wake-r       r
     :wake-w       w
     :wake-buf     (ffi/alloc 64)
     :wake-pending (atom false)
     ;; the wake fds are closed by the poller on exit, and a worker can still
     ;; be about to write to them; the lock and flag keep a write off an fd
     ;; number that may already belong to another socket
     :wake-lock    (Object.)
     :wake-closed? (atom false)}))

(defn- wake-poller!
  "Make the poller's current poll(2) return, at most one byte per round."
  [parked]
  (when (cas! (:wake-pending parked) false true)
    (locking (:wake-lock parked)
      (when-not @(:wake-closed? parked)
        (native/c-send (:wake-w parked) (:wake-buf parked) 1 0)))))

(defn- drain-wake!
  "Empty the wake socket, then lower :wake-pending. In that order: the flag
  is up only while exactly one byte is owed or in the socket, so a park that
  finds it up skips its write, and its conn (already in the set) is seen by
  the next round. Lowering it first let a park write during the drain, the
  drain eat that byte, and the flag stay up with nothing behind it — after
  which no park ever woke the poller again and every request on a parked conn
  waited out a full slice (ab -k -c 10 stalled within ~4k requests). A byte
  written after the drain but before the flag goes down stays in the socket
  and costs one spurious round, nothing more."
  [parked]
  (loop []
    (let [[n _] (native/c-recv (:wake-r parked) (:wake-buf parked) 64 0)]
      (when (pos? n) (recur))))
  (reset! (:wake-pending parked) false))

(defn- close-parked!
  "Free the wake socket and its buffer. Only the poller calls this, on exit."
  [parked]
  (locking (:wake-lock parked)
    (reset! (:wake-closed? parked) true)
    (native/c-close (:wake-r parked))
    (native/c-close (:wake-w parked))
    (ffi/free (:wake-buf parked))))

(def ^:private fresh-conn-wait-ms
  "How long a worker waits on a just-accepted plaintext conn for its first
  request before parking it. Long enough to cover a client's connect-then-send
  on any sane network, so the ordinary conn is read straight away instead of
  taking a poller round trip; short enough that a conn that connects and says
  nothing holds a worker for no time worth counting."
  50)

(defn- readable-within?
  "True when conn has something to read (data, EOF or an error) within ms."
  [conn ms]
  (let [revents (native/poll-one conn native/pollin ms)]
    (pos? (bit-and (max revents 0) native/poll-readable))))

(def ^:private served-linger-ms
  "How long a worker that has just answered keeps watching its own conn for
  the next request before parking it, while no other conn is waiting for a
  worker. A client that asks again at once (ab -k, a page's next asset) is
  then read straight away, without the park, poll and hand-off: with the
  park on every response, ab -k -c 10 against 10 workers read 43k req/s
  against 76-102k when each worker kept its conn."
  50)

(defn- linger-readable?
  "Should the worker read conn's next request itself (true) or park it
  (false)? Watches conn for up to ms in 1ms poll slices, and parks at once
  whenever a conn is waiting for a worker (waiting?) — even with the next
  request already there. A worker that gave way only when its own conn went
  quiet never gave way to a client that never paused: under ab -k -c 100 the
  first 10 conns held all 10 workers and the other 90 waited ~240ms for their
  first answer. Parking a readable conn costs it nothing but its turn: the
  poller sees it readable at once and queues it behind the conn that was
  waiting. Measured against letting a busy conn keep its worker for a 1ms or
  5ms quantum first: p99 4ms against 17ms and 40ms at c=100, for ~5% of
  throughput."
  [conn ms waiting?]
  (let [until (+ (System/currentTimeMillis) ms)]
    (loop []
      (cond
        (waiting?) false
        (readable-within? conn 1) true
        (>= (System/currentTimeMillis) until) false
        :else (recur)))))

(defn- unpark!
  "Take one conn off the parked set, once only, and with it the parked set's
  ownership. Returns its entry if this call is what removed it, nil if it was
  already gone (handed on, expired, or taken back by its parker on a stop).
  A conn readable in two consecutive poll snapshots is handed on once.

  The removal is the swap that saw the conn in the set: of any number of
  callers racing on one conn, exactly one gets an old value holding it."
  [parked conn]
  (let [[old _] (swap-vals! (:entries parked) dissoc conn)]
    (when-let [{:keys [entry]} (get old conn)]
      (reset! (:parked? entry) false)
      entry)))

(defn- park!
  "Put an idle conn on the parked set, taking over its ownership from the
  worker that served it. Returns :parked, which read-request passes through
  unchanged (a keyword from idle-recv! is returned as the status), so
  serve-connection leaves its loop without releasing the conn. Only for a
  plaintext conn: a TLS session lives inside the worker's serve-tls call and
  cannot be handed to another worker — the caller decides.

  A park that lands after the server stopped could otherwise outlive the
  poller: the poller sweeps the set once running? is false and exits, and a
  worker finishing its last response a moment later would park a conn nobody
  watches or closes. So running? is read after the conn is in the set, and a
  stopped server's parker takes its conn back off — if the poller's final
  sweep has not already taken it — and answers 0, which read-request reads
  as the peer gone and the worker releases as the conn's owner again."
  [parked entry ka-ms running?]
  (reset! (:parked? entry) true)
  (swap! (:entries parked) assoc (:conn entry)
         {:entry entry :deadline (+ (System/currentTimeMillis) ka-ms)})
  (if (and (not @running?) (unpark! parked (:conn entry)))
    0
    (do (wake-poller! parked) :parked)))

(defn- failure-kind
  "What went wrong, when the call site did not say: an ex-data tag we set
  ourselves, or a plain crash — which is any throwable the handler raised."
  [t]
  (case (:type (ex-data t))
    :ring-chez/nil-response    :nil-response
    :ring-chez/handler-timeout :timeout
    :crash))

(defn- handle-failure
  "Every abnormal handler completion lands here (Igropyr's on-failure
   semantics). The hook gets one attempt: a throw or a non-map/nil return
   falls back to the plain 500, and the worker always survives. The returned
   map goes through http/send-response like any handler response, so keep-alive
   is preserved across a failure.

   info is Igropyr's failure alist — {:kind :elapsed-ms} — handed to the hook
   as :ring-chez/failure on the request rather than as a third argument, so
   hooks written against the two-argument shape keep working. The fallback
   status follows the kind: a timeout may well succeed on retry (503), a
   crash is the server's own fault (500)."
  ([on-failure request t] (handle-failure on-failure request t nil))
  ([on-failure request t info]
   (let [kind    (or (:kind info) (failure-kind t))
         request (assoc request :ring-chez/failure (assoc info :kind kind))]
     (or (when on-failure
           (let [r (try (on-failure request t) (catch Throwable _ nil))]
             (when (and (map? r) (contains? r :status)) r)))
         (if (= :timeout kind)
           {:status 503 :headers {"Content-Type" "text/plain"}
            :body "Service Unavailable"}
           {:status 500 :headers {"Content-Type" "text/plain"}
            :body "Internal Server Error"})))))

(defn- ws-guard-decision
  "Igropyr's ws-reject, Ring-shaped: a guard may refuse an upgrade BEFORE
   the 101 is sent — an unauthenticated peer never gets the socket. Returns
   :upgrade, or a response map to serve instead: a map carrying :status is
   the guard's answer, nil/false is a bare 403, and a throw routes through
   handle-failure so :on-failure observes it."
  [guard request on-failure]
  (if-not guard
    :upgrade
    (let [v (try (guard request)
                 (catch Throwable t
                   (handle-failure on-failure request t {:kind :ws-guard})))]
      (cond
        (and (map? v) (contains? v :status)) v
        v :upgrade
        :else {:status 403 :headers {"Content-Type" "text/plain"}
               :body "Forbidden"}))))

(defn- ws-subprotocol
  "A Ring websocket response's :ring.websocket/protocol when it is a token
  safe to put in a header, else nil."
  [resp]
  (let [v (:ring.websocket/protocol resp)]
    (when (and (string? v) (re-matches #"[!#$%&'*+.^_`|~0-9A-Za-z-]+" v))
      v)))

(defn- ws-takeover!
  "Answer request's opening handshake with a 101 and run session-fn, a fn of
  the new ring-chez.websocket Session, until it returns. The connection is
  not reused afterwards. The session runs on a plain thread (see :run!) whose
  recv blocks bounded by SO_RCVTIMEO, so the blocking mode the fiber strategy
  set aside at accept is restored first. Post-101 there is no response to
  serve, so close IS the truncation signal (Igropyr); on-failure still sees a
  session that throws.

  The session inherits whatever the head read overshot into (leftover): a
  client may pipeline its first frames in the same segment as the upgrade
  request, and dropping them parked the session on bytes already delivered.
  It carries the upgrade request as :request, so the handler can read its
  path, query and headers."
  [conn io send! request leftover on-failure subprotocol session-fn]
  (when (send! conn (str "HTTP/1.1 101 Switching Protocols\r\n"
                         "Upgrade: websocket\r\n"
                         "Connection: Upgrade\r\n"
                         "Sec-WebSocket-Accept: "
                         (ws/accept-token (get-in request [:headers "sec-websocket-key"]))
                         "\r\n"
                         (when subprotocol (str "Sec-WebSocket-Protocol: " subprotocol "\r\n"))
                         "\r\n"))
    (native/set-blocking! conn true)
    ;; the session owns the fd now and bounds an idle peer with its own
    ;; SO_RCVTIMEO; the deadline is already suspended for everything past the
    ;; read, so the sweeper leaves it be
    ((:run! io) #(try (session-fn (assoc (ws/make-session conn leftover
                                                          (when-let [f (:session-io io)] (f)))
                                         :request request))
                      (catch Throwable t
                        (try (when on-failure
                               (on-failure
                                 (assoc request :ring-chez/failure {:kind :ws-session})
                                 t))
                             (catch Throwable _ nil)))))))

(def ^:private bad-handshake
  {:status 400 :headers {"Content-Type" "text/plain" "Connection" "close"}
   :body "Bad WebSocket Handshake"})

;; cfg: everything about the server that does not vary per connection —
;; the swappable handler boxes, the hooks, and every bound and timeout. It
;; is built once in run-server and threaded through unchanged. It used to be
;; fourteen positional arguments on connection-loop, worker and fiber-serve,
;; which is why the last few options were miserable to add and why the call
;; sites were unreadable.
(defn- serve-connection [conn conn-info cfg io deadline entry]
  (let [{:keys [handler-box ws-handler-box ws-guard on-failure ka-ms max-bytes
                max-header-bytes request-timeout-ms write-timeout-ms
                handler-timeout-ms stats]} cfg]
  (socket/set-rcvtimeo! conn ka-ms)
  (socket/set-sndtimeo! conn write-timeout-ms)
  ;; the sweeper's claimed-silent arm stops here: past this line the conn has
  ;; an owner that is provably running its serving loop, and only the loop's
  ;; own deadlines (ka-ms per read, write-timeout-ms per write) govern it
  (reset! (:serving? entry) true)
  ;; a conn taken off the channel starts unserved, whoever parked it before:
  ;; its next idle read is a first request to READ, not a conn to park
  (reset! (:served? entry) false)
  (let [recv!      (:recv! io)
        ;; RFC-0017: the idle read means two different things. On the first
        ;; pass of the loop it is a conn just taken off the channel, which
        ;; must be READ (its first request is in the socket or on its way).
        ;; Every later pass follows a response, and on the threads strategy
        ;; that idle conn is PARKED and the worker goes back to the pool. The
        ;; strategy's idle-recv! tells them apart by the entry's :served?,
        ;; which this loop raises after the first answer. Not an argument:
        ;; http/read-request calls (idle-recv! conn buf), this wrapper adds the
        ;; entry, and serve-tls's wrapper passes (conn buf entry) on — so the
        ;; strategy's closure always sees all three and nothing else.
        idle-recv! (if-let [f (:idle-recv! io)]
                     (fn [conn buf] (f conn buf entry))
                     recv!)
        send!      (or (:send! io) http/send-all)]
    (loop [acc http/no-bytes]
      ;; deadline: the read of this request (idle wait or mid-request trickle)
      ;; must finish within ka-ms of starting — the fibers-strategy sweeper
      ;; closes the conn past it (a parked read wakes as :closed). nil on the
      ;; threads strategy, where SO_RCVTIMEO already bounds every recv.
      (when deadline (reset! deadline (+ (System/currentTimeMillis) ka-ms)))
      (let [r (http/read-request
                conn acc
                {:max-bytes max-bytes
                 :max-header-bytes max-header-bytes
                 :recv! recv!
                 :idle-recv! idle-recv!
                 :request-timeout-ms request-timeout-ms
                 ;; Expect: 100-continue — answered before the body is
                 ;; collected, or the client waits out its own timeout first
                 :continue! #(send! conn "HTTP/1.1 100 Continue\r\n\r\n")
                 ;; fibers: a parked read ends only when the sweeper closes the
                 ;; fd, so the deadline it enforces has to be the tighter of
                 ;; the idle timeout and this request's own deadline
                 :arm-read! (when deadline
                              (fn [request-deadline]
                                (reset! deadline
                                        (min (+ (System/currentTimeMillis) ka-ms)
                                             (or request-deadline Long/MAX_VALUE)))))})
            ;; the read is over: whatever happens next — a handler, a stream,
            ;; a websocket session, an error response — is not the peer
            ;; failing to send, so nothing below this point may be reaped for
            ;; taking longer than ka-ms. Writes re-arm it for themselves (see
            ;; fiber-io); the next iteration re-arms it for the next read.
            _ (when deadline (reset! deadline no-deadline))
            ;; resolved AFTER the read, not before: the read parks for as long
            ;; as the peer is idle, and a swap during that wait must reach this
            ;; request rather than the one after it
            handler    @handler-box
            ws-handler @ws-handler-box]
;; identical?, not =: these are literal keywords, and = costs 0.2 us
        ;; against a map, which is what r almost always is
        (cond
          (identical? :bad r) (send! conn (http/response->parts
                                   {:status 400 :headers {"Content-Type" "text/plain"}
                                    :body "Bad Request"} false))
          (identical? :too-big r) (send! conn (http/response->parts
                                       {:status 413 :headers {"Content-Type" "text/plain"
                                                              "Connection" "close"}
                                        :body "Payload Too Large"} false))
          (identical? :headers-too-big r) (send! conn (http/response->parts
                                               {:status 431 :headers {"Content-Type" "text/plain"
                                                                      "Connection" "close"}
                                                :body "Request Header Fields Too Large"} false))
          (identical? :timeout r) (send! conn (http/response->parts
                                       {:status 408 :headers {"Content-Type" "text/plain"
                                                              "Connection" "close"}
                                        :body "Request Timeout"} false))
          (identical? :unsupported r) (send! conn (http/response->parts
                                           {:status 501 :headers {"Content-Type" "text/plain"
                                                                  "Connection" "close"}
                                            :body "Not Implemented"} false))
          (map? r)
          (let [{:keys [request error]} (http/framed-request->ring (:head r) (:body r) conn-info)
                ;; Ring SPEC: the client certificate a :tls handshake verified, and
                ;; the key only when there is one
                request (if-let [cert (:ssl-client-cert conn-info)]
                          (some-> request (assoc :ssl-client-cert cert))
                          request)]
            (cond
              error (send! conn (http/response->parts error false))
               ;; A 101 ends HTTP framing: every byte after the head is read
               ;; as websocket frames. An upgrade that ALSO declares a body has
               ;; two readings — body then frames, or frames straight away —
               ;; and the declared octets would reach the frame parser as if
               ;; they were frames. Refuse the ambiguity before the handshake
               ;; (Igropyr http.sc:1598).
               (and ws-handler (upgrade-request? request) (some? (:body request)))
               (send! conn (http/response->parts
                             {:status 400 :headers {"Content-Type" "text/plain"
                                                    "Connection" "close"}
                              :body "Bad Request"} false))

               ;; an upgrade attempt this server cannot complete is answered as
               ;; a failed handshake, not handed to the Ring handler
               (and ws-handler (upgrade-attempt? request) (not (upgrade-request? request)))
               (send! conn (http/response->parts
                             {:status 400 :headers {"Content-Type" "text/plain"
                                                    "Connection" "close"}
                              :body "Bad WebSocket Handshake"} false))

               (and ws-handler (upgrade-request? request))
               ;; websocket takeover: 101, then the session owns the fd until it
               ;; returns; the connection is not reused afterwards. The session
               ;; runs on a plain thread (see :run!) whose recv blocks bounded
               ;; by SO_RCVTIMEO — restore the blocking mode the fiber strategy
               ;; set aside at accept.
               (let [decision (ws-guard-decision ws-guard request on-failure)]
                 (if-not (= :upgrade decision)
                   ;; refused before any handshake bytes: the guard's response
                   ;; goes through the normal send path, so the connection
                   ;; stays keep-alive-usable and no session ever runs
                   (when (http/send-response conn request decision (:take! io) send!)
                     (reset! (:served? entry) true)
                     (recur (:leftover r)))
                   (ws-takeover! conn io send! request (:leftover r) on-failure nil ws-handler)))
              :else
               (let [_ (do (swap! (:requests stats) inc) (swap! (:active stats) inc))
                     ;; one report per request: a handler that throws just as
                     ;; the deadline fires would otherwise call the hook twice,
                     ;; once from each path. Whoever claims first reports; the
                     ;; loser's work is abandoned along with the rest of it.
                     claim!   (let [claimed (atom false)]
                                #(cas! claimed false true))
                     started  (when (pos? handler-timeout-ms) (System/currentTimeMillis))
                     ;; NOT `r`: that is the read, and its :leftover carries
                     ;; the pipelined bytes this loop recurs on
                     ran ((:run-timed! io)
                          #(try (handler request)
                                (catch Throwable t
                                  (if (claim!)
                                    (handle-failure on-failure request t)
                                    ;; the deadline already answered this request
                                    {:status 500})))
                          handler-timeout-ms)
                     resp (cond
                            ;; past :handler-timeout-ms: nothing waits for the
                            ;; handler, the connection is usable again, and the
                            ;; interrupt run-timed! fired unwinds the handler
                            ;; at its next reduction so its thread is reclaimed
                            ;; (Igropyr stuck-ms kills the worker outright;
                            ;; jolt's interrupt is the cooperative equivalent)
                            (identical? timed-out ran)
                            (let [info {:kind :timeout
                                        :elapsed-ms (- (System/currentTimeMillis) started)}
                                  t (ex-info "handler timed out"
                                             {:type :ring-chez/handler-timeout
                                              :timeout-ms handler-timeout-ms})]
                              (if (claim!)
                                (handle-failure on-failure request t info)
                                (handle-failure nil request t info)))

                            (map? ran) ran

                            ;; nil is a failure per Ring (Jetty answers 500),
                            ;; tagged so a hook can tell it from a throw
                            :else
                            (handle-failure on-failure request
                                            (ex-info "handler returned nil"
                                                     {:type :ring-chez/nil-response})))
                    ;; retire under accept pressure: another connection is
                    ;; waiting for this worker, so decline keep-alive and free
                    ;; it instead of parking on an idle conn while others
                    ;; starve. Only when no pipelined request is already
                    ;; buffered — serving that costs no park.
                    ;; A Ring 1.11 websocket response ({:ring.websocket/listener
                    ;; l}) is not served at all but taken over (below). One
                    ;; lookup on the response map: all an ordinary response pays.
                    ws-listener (:ring.websocket/listener resp)
                    resp (if (and (nil? ws-listener)
                                  (io :retire?)
                                  (http/keep-alive? request)
                                  (zero? (alength ^bytes (:leftover r)))
                                  ;; last: it reserves the retirement
                                  ((io :retire?) entry))
                           (update resp :headers #(assoc (or % {}) "Connection" "close"))
                           resp)]
                (if (some? ws-listener)
                  ;; the request is over once the handshake is: a session can
                  ;; last for hours, and is not a request in flight
                  (do (swap! (:active stats) dec)
                      ;; the same checks as the :ws-handler path: only a whole
                      ;; RFC 6455 handshake with no declared body is upgraded
                      (if (and (upgrade-request? request) (nil? (:body request)))
                        (ws-takeover! conn io send! request (:leftover r) on-failure
                                      (ws-subprotocol resp)
                                      #(ws/run-listener! % ws-listener))
                        (send! conn (http/response->parts bad-handshake false))))
                (let [reusable (try (http/send-response conn request resp (:take! io) send!)
                                    ;; a throw while the body goes out (a stream
                                    ;; chunk that is not a string or bytes)
                                    ;; comes after the head, so there is no
                                    ;; response left to give and the connection
                                    ;; closes; on-failure still observes it
                                    ;; rather than the stream just stopping
                                    (catch Throwable t
                                      (try (when on-failure
                                             (on-failure (assoc request :ring-chez/failure
                                                                {:kind :stream})
                                                         t))
                                           (catch Throwable _ nil))
                                      (throw t))
                                    (finally (swap! (:active stats) dec)))]
                  (when reusable
                    (reset! (:served? entry) true)
                    (recur (:leftover r))))))))
          ;; idle-recv! parked this conn (RFC-0017): the parked set owns it now
          ;; and a worker will pick it up when it is readable. The worker must
          ;; not release it — see worker.
          (identical? :parked r) :parked
          :else nil))))))

(def ^:private sweep-deadline-ms
  "How long a connection may sit registered but UNSERVED — unclaimed by any
  owner, or claimed by one that never entered its serving loop — before the
  sweeper gives up on it (see start-sweeper!). The clock starts only once
  somebody is provably responsible for the conn — a worker has taken it off
  the work channel, or the fiber has been spawned — so it never runs on a
  conn that is merely queued behind a busy pool.

  Either handoff costs microseconds, so 500ms is two-plus orders of headroom;
  and a false reap is now cheaper than what it guards against: the conn is
  ANSWERED (503, Connection: close — see answer-unclaimed!), so a client
  crossed by one retries immediately instead of waiting, and a conn nothing
  has claimed this long is one the client has already been waiting on with
  no response at all."
  500)

(defn- register-conn!
  "Enter one accepted connection in the server's live set. Registered at
  ACCEPT, not when a worker claims it: a conn still sitting in the work
  channel when the server stops has no worker to close it, and used to leak
  its fd.

  Teardown has two separate once-only steps: :owned? the claim on releasing
  the fd, and :fd the state of the socket itself — shut down by whoever ends
  the conn, closed only by its owner. See fd-down! and conn-down!.

  :claim-by is the deadline for somebody taking responsibility at all, armed
  by whoever hands the conn on (see sweep-deadline-ms) and no-deadline until
  then; :pending? is this conn's own membership in the threads strategy's
  accept-pressure count, so leaving that count is once-only per conn rather
  than a bare decrement at each exit (see pending-done!)."
  [conns conn peer poller? tls?]
  (let [entry (cond-> {:conn conn :peer peer :tls? tls?
                       :fd        (atom :open)
                       :owned?    (atom false)
                       :claim-by  (atom no-deadline)
                       :serving?  (atom false)
                       :pending?  (atom false)
                       :retiring? (atom false)
                       ;; threads strategy: when this conn entered the work
                       ;; queue (acceptor stamps it; see retire-for-pressure!)
                       :queued-at (atom 0)
                       ;; threads strategy, plaintext: false while a worker
                       ;; serves this conn's first request, true once it has
                       ;; answered one — the next idle read parks it (RFC-0017)
                       :served?   (atom false)
                       ;; threads strategy, plaintext: true while this conn
                       ;; sits in the parked set (RFC-0017) — see claim-close!
                       :parked?   (atom false)
                       ;; true on a conn the poller has handed back to the
                       ;; workers and no worker has taken yet: the take is a
                       ;; re-adopt of ownership the parked set already held
                       :adopt?    (atom false)}
                poller? (assoc :poller? true
                               ;; the sweeper's deadline; armed by fiber-io
                               :deadline (atom Long/MAX_VALUE)))]
    (swap! conns conj entry)
    entry))

(defn- conn-forget!
  "Drop the conn's jolt.io-poller registration, waking a fiber parked on it.
  Only the fibers path has one."
  [entry]
  (when (:poller? entry) (poller/forget! (:conn entry))))

(defn- conn-down!
  "Take one connection out of service WITHOUT releasing its fd number. This is
  what the sweeper and a stop call; only the conn's owner releases it.

  shutdown(SHUT_RDWR) makes every pending and subsequent read on the fd answer
  EOF and every write EPIPE, so whoever holds it unwinds on its own — and,
  unlike close(), it leaves the fd NUMBER allocated. That distinction is the
  whole point. This used to be close() followed by poller/forget!, and forget!
  RESUMES the fiber parked on the fd; its retry recv was assumed to answer
  EBADF. But close() had already freed the number, and a resumed fiber does
  not run until the scheduler reaches it, so an acceptor could be handed that
  number first — and the woken fiber's recv then read a LIVE connection
  belonging to somebody else, answering it out of its own stopped server's
  handler. Measured at ~2.5% of responses under stop/restart churn.

  forget! after shutdown is safe in a way forget-before-close never was: the
  retry recv sees EOF, not EAGAIN, so it cannot re-park on a dead
  registration. Both run inside fd-down!'s :downing section, so an owner
  releasing at the same moment waits for them before it closes."
  [entry]
  (fd-down! (:fd entry) (:conn entry) nil #(conn-forget! entry)))

(defn- claim-close!
  "Take responsibility for releasing this conn's fd. Exactly one caller wins:
  the worker or fiber that serves it, or a stop for a conn that no worker
  ever claimed. A caller that LOSES must not touch the fd again — the winner
  may already have released the number to another socket.

  A conn arriving from the poller (RFC-0017) is the one case where ownership
  changes hands while the conn lives. The worker that parked it left :owned?
  set and gave the conn to the parked set; unpark! then handed it on. For
  that conn :owned? is already true and the claim is a re-adopt, marked by
  :adopt? — set by the hand-off, lowered here. It is not inferred from
  :owned?: a stop's own pass releases the conns nobody owns by LOSING
  this claim, and a conn a worker is serving must keep making it lose."
  [entry]
  (or (cas! (:adopt? entry) true false)
      (cas! (:owned? entry) false true)))

(defn- pending-done!
  "Take one conn out of the threads strategy's accept-pressure count, exactly
  once however it leaves: claimed by a worker, released by the acceptor
  because it was never handed over, or reaped unclaimed by the sweeper.

  Once-only per conn, and not a bare decrement at each of those places,
  because a conn lost between the take and the claim used to leave the count
  raised for the life of the server — and `pending` stuck above zero is
  retirement firing on every response, which is keep-alive declined on every response
  from then on."
  [pending entry]
  (when (cas! (:pending? entry) true false)
    (swap! pending dec)))

(defn- conn-release!
  "Release one conn's fd, exactly once, by whoever claimed it. Everything that
  is not the owner calls conn-down! instead.

  The owner shuts the conn down itself when nobody has, and waits out a
  shutdown another caller is still inside (fd-release!): only once that
  caller's syscalls have returned may the number be freed.

  forget! before close here, the opposite of the old order and safe for the
  opposite reason: the owner is unwinding, so no reader is left to see EAGAIN
  and re-park. Forgetting AFTER the close would race the freed fd number into
  another socket's registration.

  The :open count is decremented here rather than in each caller's finally, so
  it is exactly-once for the same reason the close is: a conn a stop releases
  before any worker claimed it never reaches a finally at all. The conn leaves
  the live set only once it is closed, so a stop that asks whether every conn
  is out of service never misses one that is still being shut down."
  [conns entry stats]
  (let [conn (:conn entry)]
    (when (fd-release! (:fd entry)
                       (fn []
                         (shutdown-fd! conn)
                         (conn-forget! entry))
                       (fn []
                         (conn-forget! entry)
                         (close-fd! conn)))
      (swap! (:open stats) dec)
      (swap! conns disj entry))))

(defn- release-expired!
  "Close every parked conn past its keep-alive deadline, as the parked set's
  owner: shutdown first, then close, once (conn-down! + conn-release!)."
  [parked conns stats now fault!]
  (doseq [[conn {:keys [deadline]}] @(:entries parked)]
    (when (>= now deadline)
      (when-let [entry (unpark! parked conn)]
        ;; the poller must survive a throwing close, and the fault must still
        ;; be seen: a release that fails here is a server fault like any other
        ;; teardown fault, not something to tidy away
        (try (conn-release! conns entry stats)
             (catch Throwable t (fault! :poller t)))))))

(defn- start-poller!
  "The thread that watches the parked set. Each round: rebuild pollfds over
  the set, poll until the earliest deadline (bounded to one slice), hand every
  readable conn to the workers, and release the ones past their deadline.

  Handing on is a rendezvous with a worker, so it is done after the poll
  returns and one conn at a time: a full pool makes this thread wait on the
  channel, and every other parked conn waits behind it, in queue order — the
  same order the acceptor's conns are in. Nothing is read here; a worker
  reads the conn once it owns it.

  A client closing a parked conn reads as POLLIN on EOF: it is handed on, and
  the worker's first recv answers :closed and releases it. One wasted take per
  client close, no fault.

  The wake socket is pollfd 0 of every round, so a park (or a stop)
  ends the current poll at once and the next round sees the new set.

  Exits when running? goes false. On the way out it releases whatever is
  still parked, as the parked set's owner (conn-release!: shutdown first,
  then close, once). A worker that parks after that sweep takes its conn back
  itself (see park!). stop-server waits for this thread."
  [parked conns stats running? hand-off! fault!]
  (async/thread
    (try
      (loop []
        (when @running?
          (let [snapshot @(:entries parked)
                conns-v  (vec (keys snapshot))
                n        (count conns-v)
                pfds     (native/alloc-pollfds (inc n))
                now      (System/currentTimeMillis)
                wait     (if (zero? n)
                           park-poll-slice-ms
                           (let [earliest (reduce min (map :deadline (vals snapshot)))]
                             (max 0 (min park-poll-slice-ms (- earliest now)))))]
            (try
              (native/init-pollfd! pfds 0 (:wake-r parked) native/pollin)
              (dotimes [i n]
                (native/init-pollfd! pfds (inc i) (nth conns-v i) native/pollin))
              (let [[rc e] (native/c-poll pfds (inc n) wait)]
                (cond
                  (pos? rc)
                  (do
                    (when (pos? (bit-and (native/pollfd-revents pfds 0) native/poll-readable))
                      (drain-wake! parked))
                    (dotimes [i n]
                      (when (pos? (bit-and (native/pollfd-revents pfds (inc i))
                                           native/poll-readable))
                        (when-let [entry (unpark! parked (nth conns-v i))]
                          (hand-off! entry)))))
                  ;; a failing poll is a server fault, and must not become a
                  ;; spin: back off one slice and rebuild the set
                  (and (neg? rc) (not (native/eintr? e)))
                  (do (fault! :poller (ex-info "parked-conn poll failed"
                                               {:type :ring-chez/poll-failed :errno e}))
                      (Thread/sleep park-poll-slice-ms))))
              (release-expired! parked conns stats (System/currentTimeMillis) fault!)
              (catch Throwable t (fault! :poller t))
              (finally (ffi/free pfds))))
          (recur)))
      (finally
        (release-expired! parked conns stats Long/MAX_VALUE fault!)
        (close-parked! parked)))))

(def ^:private pressure-grace-ms
  "How long the conn at the head of the queue must have waited before a busy
  worker gives up its keep-alive for it. Retiring costs the retired conn a
  reconnect, and the worker that just answered is itself about to park and
  take that conn — within microseconds. Retiring on that read as pressure and
  fed itself: each retirement was a reconnect, the reconnect queued, and one
  queued conn cost a live client its keep-alive every time (measured on jolt
  0.8.30: 497 retirements in a 2000-request burst, every one at pending=1
  idle=0 retiring=0, every one spent by the same worker parking right after).
  The idle path keeps its own, longer grace (2000ms, in idle-poll-recv!); this
  one bounds the first byte of a conn that is genuinely stuck behind a full
  pool, so it is short — far under the reconnect it replaces."
  100)

(defn- oldest-wait
  "Milliseconds the longest-waiting still-queued conn has been waiting; 0 when
  none is queued. The queue is the conns whose :pending? flag is still set."
  [conns]
  (let [now (System/currentTimeMillis)]
    (->> (seq @conns)
         (filter #(and @(:pending? %) (pos? @(:queued-at %))))
         (map #(- now @(:queued-at %)))
         (reduce max 0))))

(defn- retire-for-pressure!
  "Decide whether this conn's worker should give it up for a conn queued
  behind the pool, and if so reserve that retirement. True only while more
  conns are waiting than there are workers already free or on their way to
  being free — idle ones parked on the channel, and ones that already retired
  a conn and have not parked yet — AND the longest-waiting of them has been
  waiting past pressure-grace-ms.

  Both halves were missing. A conn counts as pending from accept until the
  rendezvous answers, so with idle workers every handoff still read as
  pressure for its few microseconds; and nothing counted the workers already
  retiring, so one queued conn retired every keep-alive that answered before
  it was claimed. Each retirement is a reconnect, and each reconnect is a new
  pending conn, so under load the two fed each other: ab -k -c 100 against a
  pool of 10 opened a new connection for ~40% of its requests, and a pool of
  128, where no conn ever waits, still did for ~25%.

  The grace is the third thing. The two counts above still retired on the
  microseconds between a worker's answer and its park, so one queued conn cost
  a live client its keep-alive on every answer until the run's keep-alives ran
  out: the ka c=100 cell of benchmark/README.md, 2-3k req/s against 40k."
  [pending pool conns entry]
  (let [p @pending
        {:keys [idle retiring] :as st} @pool]
    (and (> p (+ idle retiring))
         (>= (oldest-wait conns) pressure-grace-ms)
         (compare-and-set! pool st (update st :retiring inc))
         (do (reset! (:retiring? entry) true) true))))

(defn- worker-parking!
  "A worker is about to wait on the work channel: it counts as idle, and the
  retirement it reserved for prev (if any) is spent — it is now the idle
  worker that retirement promised. One swap, so the worker is never counted
  as neither."
  [pool prev]
  (let [spent? (and prev (cas! (:retiring? prev) true false))]
    (swap! pool (fn [st] (cond-> (update st :idle inc)
                           spent? (update :retiring dec))))))

;; A handshake is bounded as a whole, not just per read: a client feeding it a byte at
;; a time would otherwise hold a worker for as long as it cared to.
(def ^:private tls-handshake-max-ms 10000)

(defn- connection-loop [conn conn-info cfg io deadline entry]
  (if-let [serve-tls (:serve-tls cfg)]
    (let [limit (min (:ka-ms cfg) tls-handshake-max-ms)
          by (+ (System/currentTimeMillis) limit)]
      (socket/set-rcvtimeo! conn limit)
      (socket/set-sndtimeo! conn (:write-timeout-ms cfg))
      ;; the conn has an owner from here, just as serve-connection would say; the
      ;; sweeper's own deadline is what ends a fiber's stalled handshake
      (reset! (:serving? entry) true)
      (when deadline (reset! deadline by))
      (serve-tls conn io by (fn [io peer]
                              ;; a client that passed verification but whose certificate
                              ;; can't be handed on gets no answer, and the operator a fault
                              (if-let [t (:ring-chez.tls/peer-error peer)]
                                ((:fault! cfg) :tls-peer-cert t)
                                (serve-connection conn (merge conn-info peer) cfg io deadline entry)))))
    (serve-connection conn conn-info cfg io deadline entry)))

(defn- worker
  "Serve connections off the work channel until it closes.

  NOTHING IN THE BODY MAY END THE LOOP, and the guard below the claim was not
  enough for that. It covered the connection — a handler that throws must not
  cost the pool a thread — but the claim, the take-side bookkeeping and above
  all conn-release! sat outside it, and conn-release! runs in a FINALLY, where
  a throw beats the catch beside it and leaves the loop with the worker.

  What that costs is not one connection. A worker that leaves is never
  replaced, so the pool shrinks for the life of the process; when the last one
  goes, the acceptor parks on the unbuffered work channel forever and the
  server answers nothing at all while still holding the port and reporting
  :active 0. Measured with a throw injected into the release path, pool of
  four: four faults, four dead workers, and every request after them timed
  out. start-worker! is the second line of the same defence."
  [base-info cfg io work conns]
  (let [fault! (:fault! cfg)]
    (loop [prev nil]
      (when-let [entry (if-let [parking! (io :parking!)]
                         (do (parking! prev)
                             (try (async/<!! work) (finally ((io :unparked!)))))
                         (async/<!! work))]
        (try
          ;; claim at take-time: pending then counts only conns accepted but not
          ;; yet claimed — decrementing in the acceptor after >!! leaves a window
          ;; where a claimed conn still reads as pressure and over-retires
          ((io :claim!) entry)
          ;; a stop releases conns nobody claimed. If it got to this one
          ;; first, the fd number may already belong to another socket, so losing
          ;; the claim means leaving the fd alone entirely.
          (when (claim-close! entry)
            ;; An escaping throwable from the conn must not kill the worker: a
            ;; dead worker shrinks the pool permanently and starves later
            ;; connections. It ends the conn like any other finish.
            (let [outcome (try
                            (connection-loop (:conn entry) (assoc base-info :remote-addr (:peer entry)) cfg io nil entry)
                            (catch Throwable _ nil))]
              ;; RFC-0017: the loop parked this conn and the parked set owns
              ;; it from here — :owned? stays set, and a worker re-adopts it
              ;; when the poller hands it back. Release only when the loop
              ;; finished the conn. A throw out of the release itself reaches
              ;; the catch below and is counted as a :worker fault; it used to
              ;; be caught by the conn's own catch, which ran the (now no-op)
              ;; release again and lost the fault.
              (when-not (identical? :parked outcome)
                (conn-release! conns entry (:stats cfg)))))
          (catch Throwable t (fault! :worker t)))
        (recur entry)))))

(defn- start-worker!
  "One pool thread, replaced if it ever leaves for a reason other than the work
  channel closing. worker guards its own body, so what is left for this to
  cover is the take and the runtime beneath it — and the point of covering it
  is that \"a dead worker shrinks the pool permanently\" stops being a property
  of the design and becomes something that cannot happen."
  [base-info cfg io work conns running?]
  (async/thread
    (loop []
      (let [failed? (try (worker base-info cfg io work conns) false
                         (catch Throwable t ((:fault! cfg) :worker-exit t) true))]
        (when (and failed? @running?)
          ;; a fault that repeats instantly would otherwise spin a core
          (Thread/sleep 10)
          (recur))))))

(def ^:private claimed-silent-headroom
  "How many sweep deadlines a CLAIMED conn gets past its expiry before the
  claimed-silent arm gives up on it (see start-sweeper!). Claimed means a
  worker took it, so the owner is alive and adjacent to serving — a GC pause
  or a descheduled worker can stretch the claim-to-loop-entry window past
  any base deadline, and reaping then would close a live connection. Four
  multiples is 2s at the 500ms default: orders above any scheduling pause,
  and still bounded when the loop truly never starts."
  4)

(defn- answer-unclaimed!
  "Best-effort 503 to a conn the sweeper is about to release for being
  unclaimed. Undertow answers an overloaded exchange with 503 and
  Connection: close rather than silence, and a conn the handoff lost
  deserves the same: its peer is waiting on a request that will never be
  served, and an answered close lets it fail fast and retry instead of
  sitting out its own timeout against a server answering everyone else.

  Never a send that can block, because the claimed-silent arm sends from
  inside fd-down!'s section, where an owner releasing the conn waits for it,
  and because the sweeper is one thread serving every deadline on the
  server: it may neither park a fiber nor wait on a busy peer — not even for
  100ms, or a burst of answered drops would delay every other reap behind
  it. A zero-timeout poll alone does not bound it: POLLOUT reserves no room,
  and an owner that resumes after the poll can fill the buffer first. So the
  socket is made non-blocking for the send, and a conn that cannot take these
  ~130 bytes right now is answered by the close or shutdown that follows
  immediately after. Nothing restores blocking mode: a shut-down socket
  answers EOF and EPIPE in either mode. Failure is fine: the answer is a
  courtesy, the release is the guarantee."
  [entry]
  (try
    (let [conn (:conn entry)]
      ;; plaintext on a TLS connection would just be a protocol error for the client
      (when (and (not (:tls? entry))
                 (pos? (bit-and (max 0 (native/poll-one conn native/pollout 0))
                           native/pollout)))
        ;; a mode change that failed leaves a socket that may block: no send
        (when-not (neg? (first (native/set-blocking! conn false)))
          (http/send-all
                conn (.getBytes (str "HTTP/1.1 503 Service Unavailable\r\n"
                                     "Content-Type: text/plain\r\n"
                                     "Connection: close\r\n"
                                     "Content-Length: 19\r\n\r\n"
                                     "Service Unavailable")
                                "UTF-8")))))
    (catch Throwable _ nil)))

(defn- start-sweeper!
  "Every 100ms, take out of service the conns that have run out of time. Both
  strategies run one; there are three deadlines and they are not the same
  thing.

  A CONNECTION NOBODY EVER CLAIMED is the first, and it runs on both
  strategies. The accept path registers a conn and then hands it on — onto the
  work channel for a worker, or into a fiber-backed go block — and the whole
  serving path hangs off the claim at the far end of that hop. A conn that is
  handed on and never claimed is therefore served by nobody, closed by nobody
  and reported by nobody: no guard is crossed, so no fault is recorded, and
  because only an OWNER may free an fd number (see conn-down!) the fd is held
  for the life of the process while the peer waits on a request that will
  never be answered. Measured on macOS under plain-mode connect churn as one
  connection in a few thousand, on both strategies, which is enough for ab to
  abort a whole benchmark cell over a server that is otherwise healthy.

  The sweeper is what closes that hole: past :claim-by it takes the claim
  ITSELF — winning the same CAS a late worker or fiber would have to win, so
  the two can never both serve the conn — releases the fd, and reports the
  loss as a server-level fault. A late owner finds the claim gone and leaves
  the conn alone, which is the rule everywhere else too.

  A CONNECTION CLAIMED BUT NEVER SERVED is the same loss one hop down: the
  owner won the claim and its serving loop never started. The sweeper cannot
  take that claim — somebody holds it — so it does what a stop does with
  a conn it cannot claim: answers the peer, shuts the conn down so the owner
  reads EOF whenever it runs, and leaves the fd number for the owner to
  release. Under a longer deadline than the unclaimed arm's, because an owner
  can be late without being gone (see claimed-silent-headroom).

  A FIBER-HELD CONN PAST ITS IDLE DEADLINE is the third, and it is the
  counterpart of SO_RCVTIMEO on the threads strategy. conn-down! wakes the
  fiber parked on the fd (forget! resumes registered waiters), so a parked
  read ends as :closed, not a hang — and the fiber, not the sweeper, is what
  then frees the fd number.

  A tick that throws must not end the sweep, for the reason a fault must not
  end a worker: this future is the only thing enforcing either deadline,
  nothing restarts it, and nothing would have reported it going away. Idle
  and dropped connections would then accumulate for the life of the process,
  each holding an fd, with the server looking entirely healthy."
  [conns stats fault! unpend!]
  (let [stop? (atom false)]
    (future
      (loop []
        (Thread/sleep 100)
        (when-not @stop?
          (try
            (let [now (System/currentTimeMillis)]
              (doseq [e @conns]
                (cond
                  ;; owned, never serving: the claim answered and then the
                  ;; serving loop never started — a worker take that was never
                  ;; scheduled back, one hop below the unclaimed loss. The peer
                  ;; gets the same answered close, and the owner (if it ever
                  ;; does run) wakes on the shutdown as EOF and unwinds.
                  ;; HEADROOM, not the bare deadline: between the claim and the
                  ;; loop's first line sits a scheduling window a GC pause or a
                  ;; descheduled worker can stretch past any base deadline, and
                  ;; reaping a conn whose owner is about to serve it would
                  ;; close a live connection under ordinary load. The unclaimed
                  ;; arm needs no such margin — nobody has the conn at all.
                  ;;
                  ;; SHUTDOWN, NOT RELEASE: this conn has an owner, and only
                  ;; the owner closes (conn-down!). Closing the number here
                  ;; hands it to the next accept, and the owner — late, not
                  ;; gone — then runs its loop on a live connection that
                  ;; belongs to somebody else. The number stays allocated
                  ;; until the owner's own finally releases it, the way
                  ;; a stop leaves every conn it cannot claim; an owner
                  ;; that never runs at all costs one fd, and is a lost pool
                  ;; thread besides. It is conn-down!'s section with the
                  ;; answer inside it, so the answer goes out before the
                  ;; shutdown makes writes EPIPE, and an owner that releases
                  ;; meanwhile waits for both before it closes the number.
                  ;;
                  ;; Subtraction, not addition: :claim-by is no-deadline
                  ;; (Long/MAX_VALUE) until the acceptor arms it, and under
                  ;; :threads the worker can own the conn before that — a sum
                  ;; would overflow there, a difference is merely negative.
                  (and @(e :owned?) (not @(e :serving?))
                       (> (- now @(e :claim-by))
                          (* sweep-deadline-ms claimed-silent-headroom)))
                  (when (fd-down! (:fd e) (:conn e)
                                  #(answer-unclaimed! e)
                                  #(conn-forget! e))
                    (fault! :claimed-silent
                            (ex-info "connection claimed but never served"
                                     {:type :ring-chez/claimed-silent
                                      :peer (:peer e)})))

                  ;; handed on, and still nobody's: the handoff lost it
                  (and (not @(e :owned?)) (< @(e :claim-by) now))
                  (when (claim-close! e)
                    (unpend! e)
                    ;; answer the peer BEFORE anything else: the release
                    ;; below shuts the fd, and after it there is no conn to
                    ;; answer with. Reclaim the fd BEFORE reporting the
                    ;; loss, not after: this sweeper is the only thing that
                    ;; will ever free this conn — the claim is taken, so no
                    ;; late owner may touch it again — and fault! writes to
                    ;; stderr, which can throw. A report that failed would
                    ;; then cost the very fd it had just won back, for the
                    ;; life of the process.
                    (answer-unclaimed! e)
                    (conn-release! conns e stats)
                    (fault! :unclaimed
                            (ex-info "connection accepted and handed on, but never claimed"
                                     {:type :ring-chez/unclaimed-conn
                                      :peer (:peer e)})))

                  ;; down, not released: the fiber that owns this conn is the
                  ;; only one allowed to free its fd number, and the shutdown
                  ;; here is what wakes it to do that
                  (and (:poller? e) (identical? :open @(e :fd)) (< @(e :deadline) now))
                  (conn-down! e))))
            (catch Throwable t (fault! :sweeper t)))
          (recur))))
    stop?))

(defn- fiber-serve
  "Serve one connection on a fiber-backed go block parked on jolt.io-poller.
  The accept loop spawns one per accepted connection — there is no fixed
  bound, and idle connections hold no thread. The spawn runs under
  *go-backend* :fiber: the default :thread backend runs go bodies on OS
  threads, where wait-ready would block the carrier instead of parking."
  [conn-info cfg entry conns]
  (let [conn     (:conn entry)
        deadline (:deadline entry)]
    (reset! deadline (+ (System/currentTimeMillis) (:ka-ms cfg)))
    (binding [async/*go-backend* :fiber]
      (async/go
        ;; a stop may have released this conn between the accept that
        ;; registered it and this go block being scheduled; if it did, the fd
        ;; number may already be another socket's and nothing here may use it
        (when (claim-close! entry)
          (try
            (connection-loop conn conn-info cfg
                             (fiber-io conn deadline (:write-timeout-ms cfg) (:handler-on-fiber cfg))
                             deadline entry)
            (catch Throwable _ nil)
            ;; the release is guarded for the reason the worker's is: it runs
            ;; in a FINALLY, where a throw beats the catch above it. Here it
            ;; costs one connection rather than a pool thread — there is no
            ;; fixed pool to shrink — but it is the same silence, and the fd
            ;; it leaks is just as gone.
            (finally
              (try (conn-release! conns entry (:stats cfg))
                   (catch Throwable t ((:fault! cfg) :conn-release t))))))))))

;; Igropyr http.sc: bad config must crash HERE, at boot — deferred to request
;; time it raises inside the reader and the connection just drops. One error
;; per throw, first failing key; unknown keys pass (forward compatibility).
(defn- validate-opts! [opts]
  (letfn [(bad! [k given expected]
            (throw (ex-info (str "run-server: " k " must be " expected)
                            {:key k :given given :expected expected})))
          (check-num [k lo hi]
            (when (contains? opts k)
              (let [v (get opts k)]
                (when-not (and (int? v) (>= v lo) (<= v hi))
                  (bad! k v (str "an integer in " lo ".." hi)))))
            (get opts k))
          (check-ifn [k]
            (when (contains? opts k)
              (let [v (get opts k)]
                (when-not (fn? v) (bad! k v "a function"))))
            (get opts k))
          (check-bool [k]
            (when (contains? opts k)
              (let [v (get opts k)]
                (when-not (boolean? v) (bad! k v "true or false"))))
            (get opts k))
          (check-host []
            (when (contains? opts :host)
              (let [v (get opts :host)]
                ;; resolvability is getaddrinfo's call, made at bind time;
                ;; boot validation checks the shape only, so names and v6
                ;; literals pass through and a bad one throws from bind
                (when-not (and (string? v) (pos? (count v)))
                  (bad! :host v "a non-empty hostname or address string"))))
            (get opts :host))]
    {:port               (check-num :port 0 65535)
     :host               (check-host)
     :worker-threads     (check-num :worker-threads 1 ##Inf)
     :ka-ms              (check-num :keep-alive-timeout-ms 1 ##Inf)
     :max-bytes          (check-num :max-request-bytes 1 ##Inf)
     :max-header-bytes   (check-num :max-header-bytes 1 ##Inf)
     :request-timeout-ms (check-num :request-timeout-ms 0 ##Inf)
     :on-failure         (check-ifn :on-failure)
     :ws-guard           (check-ifn :ws-guard)
     :write-timeout-ms   (check-num :write-timeout-ms 0 ##Inf)
     :handler-timeout-ms (check-num :handler-timeout-ms 0 ##Inf)
     :reuse-port         (check-bool :reuse-port)
     :handler-on-fiber   (check-bool :handler-on-fiber)}))

(defn- make-tls-context [tls]
  (when-not (map? tls)
    (throw (ex-info "run-server: :tls must be a map of :cert-file and :key-file"
                    {:key :tls :given tls})))
  (require 'ring-chez.tls)
  ((resolve 'ring-chez.tls/make-context) tls))

(defn run-server
  "Start the server; return a handle {:socket :port :host :running}. opts:
    :port                  listen port (default 3000); 0 for any free port,
                           which the returned handle's :port names
    :host                  interface to bind, as an IPv4 address (default
                           \"127.0.0.1\"); \"0.0.0.0\" for every interface
    :strategy              :threads (default) — fixed worker pool, one thread
                           per busy connection, :worker-threads of them
                           (default = available processors); slow or idle
                           keep-alive connections occupy a worker each.
                           :fibers — one fiber-backed go block per connection
                           parked on jolt.io-poller (kqueue, epoll or
                           WSAPoll); idle keep-alive connections pin no
                           thread. Blocking handlers and websocket sessions
                           still run on threads, but only while actually
                           working. Needs jolt.io-poller's readiness
                           backend (kqueue, epoll or WSAPoll); throws on a
                           platform without one.
    :worker-threads        worker pool size (threads strategy)
                            (default = available processors); slow or idle
                            keep-alive connections occupy a worker each,
                            but under accept pressure keep-alive is declined
                            (Connection: close) so queued connections never
                            starve
    :keep-alive-timeout-ms idle keep-alive timeout (default 30000)
    :handler-timeout-ms    how long one handler call may take (default 0 =
                           no deadline). Past it the request is answered
                           through :on-failure, then a plain 503, and the
                           worker goes back to serving; the abandoned
                           handler's thread is not reclaimed. Costs a thread
                           handoff per request under :threads (~15-25%
                           throughput), nothing under :fibers
    :handler-on-fiber      run the handler on the connection's fiber instead of
                           handing it to a thread (default false; :fibers only,
                           and not with :handler-timeout-ms, since a deadline
                           needs a thread to walk away from). Saves two thread
                           wakes per request. A handler that blocks somewhere
                           the runtime cannot see holds its carrier and every
                           fiber on it: see the README
    :tls                   {:cert-file :key-file}, both PEM paths, to serve HTTPS
                           (and wss) on this port, with either strategy.
                           :cert-file may hold the whole chain, leaf first.
                           TLS 1.2 or newer. Throws here on a file that is
                           missing or a key that does not match. Needs OpenSSL,
                           loaded only when this is set. :client-auth :need or
                           :want with :client-ca-file (PEM CAs) verifies client
                           certificates; a verified one reaches the handler as
                           :ssl-client-cert, an X509Certificate
    :reuse-port            bind with SO_REUSEPORT (default false), so several
                           processes can share the port and the kernel spreads
                           connections over them (Linux)
    :max-request-bytes     request cap (default 1048576; 413/431 beyond)
    :ws-handler            fn of a ring-chez.websocket Session, run when a
                           websocket upgrade request arrives. The session's
                           :request is the upgrade request. Without it, upgrade
                           requests reach the Ring handler, which may answer
                           with a Ring 1.11 {:ring.websocket/listener l}
                           response (see ring-chez.websocket/run-listener!)."
  [handler opts]
  (let [strategy (get opts :strategy :threads)]
    (when-not (contains? #{:threads :fibers} strategy)
      (throw (ex-info "run-server: :strategy must be :threads or :fibers"
                      {:strategy strategy :given opts})))
    (when (and (= :fibers strategy) (not (poller/available?)))
      (throw (ex-info (str "run-server: :strategy :fibers needs jolt.io-poller, "
                           "which has no backend on this platform; use :threads")
                      {:key :strategy :given strategy :os native/os})))
    (let [v      (validate-opts! opts)
          _      (when (:handler-on-fiber v)
                   (when-not (= :fibers strategy)
                     (throw (ex-info "run-server: :handler-on-fiber needs :strategy :fibers"
                                     {:key :handler-on-fiber :given strategy})))
                   (when (pos? (or (:handler-timeout-ms v) 0))
                     (throw (ex-info (str "run-server: :handler-on-fiber cannot be combined with "
                                          ":handler-timeout-ms: a handler on the connection's "
                                          "fiber cannot be walked away from")
                                     {:key :handler-on-fiber
                                      :given (:handler-timeout-ms v)}))))
          port   (or (:port v) 3000)
          n      (or (:worker-threads v) (.availableProcessors (Runtime/getRuntime)))
          ka-ms  (or (:ka-ms v) 30000)
          ws-handler (get opts :ws-handler)
          ws-guard (get opts :ws-guard)
          on-failure (get opts :on-failure)
          max-bytes (or (:max-bytes v) 1048576)
          ;; the head is capped separately from the body (Igropyr header-limit,
          ;; 8 KiB): a request may legitimately carry a megabyte of body, a
          ;; head may not, and parsing one is not linear in its size
          max-header-bytes (or (:max-header-bytes v) 8192)
          ;; how long ONE request may take to arrive, however steadily it
          ;; dribbles. The idle timeout only bounds the GAP between segments
          ;; and re-arms on every one, so without this a client sending a byte
          ;; just inside it holds a worker indefinitely — slowloris, at
          ;; trivial cost to the attacker. 0 disables.
          request-timeout-ms (or (:request-timeout-ms v) 60000)
          write-timeout-ms (or (:write-timeout-ms v) 30000)
          ;; how long the HANDLER may take. Igropyr kills a worker stuck past
          ;; stuck-ms and replaces it; we cannot kill a thread, but we can
          ;; stop waiting for one — which reclaims the worker, the fd and the
          ;; connection, and answers the client 503 instead of never.
          ;;
          ;; OFF by default, because enforcing it means running the handler
          ;; off the worker thread (it cannot be abandoned from its own
          ;; stack) and that handoff measures 15-25% of throughput on the
          ;; threads strategy — a cost every request pays for a failure most
          ;; servers never have. Under :fibers the handler is already on a
          ;; thread and the deadline measures free, so a fibers server can
          ;; turn it on for nothing. See the README.
          handler-timeout-ms (or (:handler-timeout-ms v) 0)
          ;; loopback by default: Igropyr binds 0.0.0.0, but this is a library
          ;; and a version bump must not put a server that was private on the
          ;; network. Opt in with :host "0.0.0.0".
          host   (or (:host v) "127.0.0.1")
          ;; loaded only on request, so a plain server never pulls in OpenSSL. Before
          ;; the bind: a bad certificate should not leave a socket behind
          tls-ctx (some-> (:tls opts) make-tls-context)
          base-info (cond-> {:server-port port :server-name host}
                      tls-ctx (assoc :scheme :https))
          ;; boxed so a running server can be re-pointed without a restart
          ;; (Igropyr http-swap! / http-set-ws!) — REPL work is the whole point
          handler-box (atom handler)
          ws-handler-box (atom ws-handler)
          stats {:open (atom 0) :requests (atom 0) :active (atom 0)
                 ;; server-level faults (see make-fault!): a wedge that used to
                 ;; be invisible is a number a caller can read
                 :faults (atom 0) :last-fault (atom nil)
                 :started (System/currentTimeMillis)}
          fault! (make-fault! stats)
          ;; everything that does not vary per connection, built once and
          ;; threaded through the serving path unchanged
          cfg {:handler-box handler-box :ws-handler-box ws-handler-box
               :ws-guard ws-guard :on-failure on-failure :fault! fault!
               :ka-ms ka-ms :max-bytes max-bytes :max-header-bytes max-header-bytes
               :request-timeout-ms request-timeout-ms
               :write-timeout-ms write-timeout-ms
               :handler-timeout-ms handler-timeout-ms
               :handler-on-fiber (boolean (:handler-on-fiber v))
               :serve-tls (when tls-ctx
                            (let [serve (resolve 'ring-chez.tls/serve)]
                              (fn [conn io by f] (serve tls-ctx conn io by f))))
               :stats stats}
          binds  (try (socket/listen-sockets host port {:reuse-port? (boolean (:reuse-port v))})
                      (catch Throwable t
                        (when tls-ctx ((resolve 'ring-chez.tls/free-context) tls-ctx))
                        (throw t)))
          fds    (:fds binds)
          ;; port 0 asks the kernel for any free port — listen-sockets unifies
          ;; the choice across every family; the handle says which
          port   (:port binds)
          running? (atom true)
          ;; what every stop of this server shares, so a second one — graceful
          ;; or forced, concurrent or late — carries on the teardown the first
          ;; began instead of repeating it: whether teardown was asked for and
          ;; whether a force was, each listen fd's state and whether its
          ;; acceptor has left, and the TLS context's (see teardown-pass!)
          stop {:requested? (atom false)
                :force?     (atom false)
                :listeners  (mapv (fn [fd] {:fd fd :state (atom :open) :exited? (atom false)})
                                  fds)
                :tls        (atom (when tls-ctx :held))
                ;; conns accepted after the stop whose close failed (close-stray!)
                :strays     (atom 0)
                :fault!     fault!}]
      (if (= :fibers strategy)
        (let [conns (atom #{})   ; live conn entries; sweeper + stop sweep them
              ;; nothing to un-count on this strategy: accept pressure and its
              ;; keep-alive retirement are the fixed pool's problem
              sweep (start-sweeper! conns stats fault! (fn [_]))
              ;; one accept loop per listen fd (RFC-0016: a name with a v4
              ;; and a v6 answer binds one socket per family); the loops
              ;; share the serve! path, the conn registry and the stats
              acceptors (mapv (fn [l]
                                (future (serve-loop l stop running?
                                                    (fn [conn peer]
                                                      (swap! (:open stats) inc)
                                                      ;; publish, THEN check — the order is the whole
                                                      ;; interlock. A stop clears running? before
                                                      ;; it sweeps, so a conn is either already in
                                                      ;; `conns` when the sweep reads it, or this read
                                                      ;; sees false and cleans up here. Reading
                                                      ;; running? first (serve-loop's cond, which is
                                                      ;; where this used to be decided) let a conn land
                                                      ;; in `conns` AFTER the sweep had passed over it,
                                                      ;; with nobody left to take it down: a stopped
                                                      ;; server went on serving it, and its fd leaked.
                                                      (let [entry (register-conn! conns conn peer true (some? tls-ctx))]
                                                        ;; the spawn below is the handoff, and from
                                                        ;; here the conn is somebody's: a go block
                                                        ;; that never runs leaves it registered,
                                                        ;; unclaimed and unserved, which is the drop
                                                        ;; the sweeper reaps and reports
                                                        (reset! (:claim-by entry)
                                                                (+ (System/currentTimeMillis) sweep-deadline-ms))
                                                        (cond
                                                          (not @running?)
                                                          (when (claim-close! entry)
                                                            (conn-release! conns entry stats))

                                                          ;; nonblock! is a syscall on a conn that is
                                                          ;; already published, and a stop releases
                                                          ;; every published conn nobody owns: unowned,
                                                          ;; the number could be freed between the
                                                          ;; register and the fcntl. So the acceptor
                                                          ;; holds the claim across the syscall and
                                                          ;; gives it back for the handoff, which the go
                                                          ;; block claims again — or a stop, if it comes
                                                          ;; first. A claim lost here is a stop's, and
                                                          ;; the conn is then left alone.
                                                          ;;
                                                          ;; nonblock! used to run before the conn was
                                                          ;; registered at all: a throw from it was then
                                                          ;; a connection nothing had a record of, so
                                                          ;; the fault said a conn was lost without
                                                          ;; leaving anything able to close it.
                                                          ;; Registered and claimed first, its owner is
                                                          ;; right here to release it.
                                                          (claim-close! entry)
                                                          (if-let [t (try (poller/nonblock! conn) nil
                                                                          (catch Throwable t t))]
                                                            (do (fault! :spawn t)
                                                                (conn-release! conns entry stats))
                                                            (do (reset! (:owned? entry) false)
                                                                ;; given back, THEN running? read again,
                                                                ;; the opposite order to a stop: a stop
                                                                ;; that came while the claim was held
                                                                ;; has passed this conn over, so it is
                                                                ;; released here; one that comes after
                                                                ;; the read finds it unowned and claims
                                                                ;; it itself, if the fiber has not.
                                                                (if @running?
                                                                  ;; the spawn, not the session: a throw
                                                                  ;; here means the go block never ran,
                                                                  ;; so this conn is still unclaimed and
                                                                  ;; releasing it is ours to do. A fault
                                                                  ;; inside the session is the fiber's
                                                                  ;; (see fiber-serve).
                                                                  (try (fiber-serve (assoc base-info :remote-addr peer)
                                                                                    cfg entry conns)
                                                                       (catch Throwable t
                                                                         (fault! :spawn t)
                                                                         (when (claim-close! entry)
                                                                           (conn-release! conns entry stats))))
                                                                  (when (claim-close! entry)
                                                                    (conn-release! conns entry stats)))))

                                                          :else nil)))
                                                    fault!)))
                              (:listeners stop))]
          {:sockets fds :socket (first fds) :port port :host host :running running?
             :tls-ctx tls-ctx
           :conns conns :sweep sweep :acceptors acceptors :acceptor (first acceptors)
           :stop stop
           :handler handler-box :ws-handler ws-handler-box :stats stats})
        (let [work  (async/chan)  ; unbuffered: acceptor parks when all workers busy
              conns (atom #{})    ; live conn entries; the stop sweep closes them
              pending (atom 0)    ; conns accepted but not yet claimed by a worker
              ;; workers parked on the channel, and workers that retired a
              ;; conn under pressure and have not parked yet (see
              ;; retire-for-pressure!)
              pool (atom {:idle 0 :retiring 0})
              ;; RFC-0017: idle plaintext keep-alive conns wait here, owned
              ;; by the set, watched by one poller instead of a worker each
              parked (make-parked)
              ;; the claim backstop runs here too: >!! answers only once a
              ;; worker has the conn, so a conn still unclaimed after that is
              ;; one the take/claim hop lost, not one queued behind a busy pool
              sweep (start-sweeper! conns stats fault! #(pending-done! pending %))
              ;; a parked conn the poller found readable goes back on the work
              ;; channel as if freshly accepted: pending and queued-at say so,
              ;; so the pressure count and its grace see it
              hand-off! (fn [entry]
                          (if-not @running?
                            ;; stopped between unpark! and here: the poller is
                            ;; still the owner, so it releases — nobody else
                            ;; will, a stop never saw this conn as its own
                            (conn-release! conns entry stats)
                            (do
                              (reset! (:adopt? entry) true)
                              (reset! (:pending? entry) true)
                              (reset! (:queued-at entry) (System/currentTimeMillis))
                              (swap! pending inc)
                              (let [handed? (try (async/>!! work entry)
                                                 (catch Throwable t
                                                   (fault! :handoff t)
                                                   false))]
                                ;; the rendezvous answering is the take, as on
                                ;; the acceptor's path; once-only either way
                                (pending-done! pending entry)
                                (when-not handed?
                                  ;; nobody will take it: stopped while we held
                                  ;; it. The parked set was its owner, so it is
                                  ;; released here — unless a stop's sweep
                                  ;; took the re-adopt first; conn-release! is
                                  ;; once-only, so the loser's call is a no-op
                                  (conn-release! conns entry stats))))))
              io (assoc threads-io
                        ;; a plaintext conn is never retired: it parks
                        ;; instead (RFC-0017). Only a TLS conn, which cannot
                        ;; leave its worker, still declines keep-alive under
                        ;; pressure.
                        :retire? #(and (:tls? %) (retire-for-pressure! pending pool conns %))
                        :parking! #(worker-parking! pool %)
                        :unparked! #(swap! pool update :idle dec)
                        :claim! #(pending-done! pending %)
                        ;; idle first read of a request. A plaintext conn with
                        ;; nothing to read is parked on the set (RFC-0017) and
                        ;; this worker goes back to the pool; the poller hands
                        ;; the conn on when it is readable, and closes it at
                        ;; the keep-alive deadline. A fresh conn gets a short
                        ;; wait first, since its request is usually a moment
                        ;; behind the connect; a served one is only checked.
                        ;; A TLS conn cannot change workers (its session lives
                        ;; in this worker's serve-tls call), so it keeps the
                        ;; worker-bound path: wait in poll(2) slices, enforcing
                        ;; the ka deadline here, and under accept pressure
                        ;; retire only after a grace of quiet. Both return the
                        ;; recv contract — n>0 data, 0 gone — or :parked, which
                        ;; read-request passes through.
                        :idle-recv! (fn [conn buf entry]
                                      (if (:tls? entry)
                                        (idle-poll-recv! conn buf ka-ms
                                                         #(retire-for-pressure! pending pool conns entry))
                                        (if (if @(:served? entry)
                                              (linger-readable? conn served-linger-ms
                                                                #(pos? @pending))
                                              (readable-within? conn fresh-conn-wait-ms))
                                          (blocking-recv! conn buf)
                                          (park! parked entry ka-ms running?)))))]
          (dotimes [_ n] (start-worker! base-info cfg io work conns running?))
          ;; one accept loop per listen fd (RFC-0016) — same shape as the
          ;; fibers arm: shared serve! path and registry, per-fd loop
          (let [acceptors
                (mapv
                 (fn [l]
                   (future
                     (serve-loop
                      l stop running?
                      (fn [conn peer]
                        (swap! (:open stats) inc)
                        ;; publish, then check — see the fibers arm. The
                        ;; put is part of the same condition: >!! answers
                        ;; false on a channel a stop has closed, and
                        ;; a conn nobody can take off it needs the same
                        ;; cleanup as one accepted after the sweep.
                        ;;
                        ;; The handoff is its own expression so the
                        ;; cleanup below runs exactly once whether the
                        ;; put answered false or threw: pending is
                        ;; decremented on the not-handed path only, and
                        ;; a throw out of the release cannot take the
                        ;; accept loop with it (see serve-loop).
                        (let [entry (register-conn! conns conn peer false (some? tls-ctx))
                              _ (do (reset! (:pending? entry) true)
                                    (reset! (:queued-at entry) (System/currentTimeMillis))
                                    (swap! pending inc))
                              handed? (try (and @running? (async/>!! work entry))
                                           (catch Throwable t
                                             (fault! :handoff t)
                                             false))]
                          (if handed?
                            ;; a worker has it — the rendezvous does not
                            ;; answer until one does — so from here an
                            ;; unclaimed conn is a lost one, not a
                            ;; queued one. Arm the backstop.
                            (do
                              ;; Pressure counts conns no worker has
                              ;; taken yet, and the rendezvous
                              ;; answering IS the take: past this point
                              ;; the conn is nobody's backlog, so
                              ;; leaving it counted retires idle
                              ;; keep-alives for the whole claim window
                              ;; over a loss that is already past the
                              ;; queue — the ka collapse measured
                              ;; 2026-09-20. Once-only either way: the
                              ;; worker's take-time claim and this both
                              ;; go through pending-done!'s CAS.
                              (pending-done! pending entry)
                              (reset! (:claim-by entry)
                                      (+ (System/currentTimeMillis) sweep-deadline-ms)))
                            (do
                              (pending-done! pending entry)
                              (try (when (claim-close! entry)
                                     (conn-release! conns entry stats))
                                   (catch Throwable t (fault! :conn-release t)))))))
                      fault!)))
                 (:listeners stop))]
            {:sockets fds :socket (first fds) :port port :host host :running running?
             :tls-ctx tls-ctx
             :work work :conns conns :sweep sweep :acceptors acceptors :acceptor (first acceptors)
             :stop stop
             :parked parked
             :poller (start-poller! parked conns stats running? hand-off! fault!)
             :handler handler-box :ws-handler ws-handler-box :stats stats}))))))

(defn swap-handler!
  "Point a running server at a new Ring handler (Igropyr http-swap!). Takes
  effect on the next request, including on connections already open."
  [server handler]
  (reset! (:handler server) handler)
  server)

(defn swap-ws-handler!
  "Point a running server at a new websocket handler, or nil to stop offering
  the upgrade (Igropyr http-set-ws!). Sessions already running are unaffected."
  [server ws-handler]
  (reset! (:ws-handler server) ws-handler)
  server)

(defn server-stats
  "A snapshot of what the server is doing: :connections open right now,
  :active requests in flight, :requests answered since boot, :uptime-ms
  (Igropyr http-stats), and the server-level fault count with the last one
  (:faults / :last-fault — see make-fault!; these are the server's own
  failures, not a handler's, which :on-failure answers)."
  [server]
  (let [{:keys [open requests active started faults last-fault]} (:stats server)]
    {:connections @open
     :active @active
     :requests @requests
     ;; server-level faults, not request failures (:on-failure has those):
     ;; anything thrown in the accept loop, a worker's take/claim/release or a
     ;; fiber's teardown, plus :unclaimed — a connection the accept handoff
     ;; lost. Nonzero means something the server recovered from happened where
     ;; nothing could report it to a caller — see make-fault!.
     :faults (if faults @faults 0)
     :last-fault (when last-fault @last-fault)
     :uptime-ms (- (System/currentTimeMillis) started)}))

;; --- stopping -------------------------------------------------------------------
;; Every stop of one server shares one teardown. A stop asks for it
;; (request-teardown!) and then runs a pass over it (teardown-pass!). Any number
;; of passes, from any number of stops, may run at once or one after another,
;; because every step of a pass is once-only per resource and a step another
;; pass is inside is left to that pass. A second stop therefore never repeats
;; the first one's cleanup — a listen fd or a connection is closed once, the TLS
;; context freed once — and a stop that the first one left unfinished, because
;; it threw or is still waiting, finishes it.

(defn- mono-ms
  "Milliseconds on the monotonic clock. A budget is measured on it, so a
  wall-clock step neither stretches nor shortens one."
  []
  (quot (System/nanoTime) 1000000))

(defn- drain!
  "Wait for in-flight requests to finish, until drain-timeout-ms has passed or
  force-stop! is called: once that has shut every connection down, there is
  nothing left to drain."
  [server drain-timeout-ms]
  (when-let [active (get-in server [:stats :active])]
    (let [give-up (+ (mono-ms) drain-timeout-ms)
          force?  (get-in server [:stop :force?])]
      (loop []
        (when (and (pos? @active) (< (mono-ms) give-up) (not @force?))
          (Thread/sleep 20)
          (recur))))))

(defn- free-tls!
  "Drop the server's reference to its TLS context, once, and only when no
  connection can still need it: the server is stopped and its live set is
  empty. A conn that a worker or fiber has claimed and not yet begun its
  handshake on still has SSL_new on the context ahead of it, and a context
  freed under it is a use after free; a session already open holds its own
  reference. Every stop pass calls this, and so does the release that empties
  the set (see request-teardown!), so the context lasts exactly as long as
  its last connection."
  [server]
  (when-let [ctx (:tls-ctx server)]
    (when (and (not @(:running server))
               (empty? @(:conns server))
               (cas! (get-in server [:stop :tls]) :held :freed))
      ((resolve 'ring-chez.tls/free-context) ctx))))

(defn- request-teardown!
  "Ask for teardown, idempotently: admission stops, and from here each listen
  fd is released as its acceptor leaves (acceptor-exited!) and the TLS context
  as the last connection is."
  [server]
  (reset! (:running server) false)
  (let [{:keys [requested? fault!]} (:stop server)
        [was _] (swap-vals! requested? (constantly true))]
    (when (and (not was) (:tls-ctx server))
      (add-watch (:conns server) ::free-tls
                 (fn [_ _ _ live]
                   (when (empty? live)
                     (try (free-tls! server)
                          (catch Throwable t (fault! :stop t)))))))))

(defn- run-step!
  "Run one teardown step. A throw is reported as a :stop fault and kept in
  caught, and the stop goes on: one bad fd must not keep the rest of the
  server in service."
  [caught fault! f]
  (try (f)
       (catch Throwable t
         (swap! caught conj t)
         (try (fault! :stop t) (catch Throwable _ nil)))))

(defn- await-down!
  "conn-down! for a stop pass, which must not pass over a conn it found still
  in service: wait while another caller is inside its shutdown (:downing) or
  an owner inside its release (:releasing, or :closing-unshut after a failed
  shutdown), and if a section threw and put the conn back to :open, shut it
  down here — a throw from that reaches the pass's fault list. The sections
  are a shutdown, a forget!, a close and a non-blocking 503
  (answer-unclaimed!), so the wait is short. It is never on force-stop!'s
  caller, whose pass runs on its own thread."
  [entry]
  (loop []
    (conn-down! entry)
    (let [s @(:fd entry)]
      (when (or (identical? s :downing) (identical? s :releasing)
                (identical? s :closing-unshut) (identical? s :open))
        (when-not (identical? s :open) (Thread/sleep 1))
        (recur)))))

(defn- teardown-pass!
  "One pass over everything a stop ends: admission (the sweeper, the work
  channel, the listen fds), every live connection, the conns nobody claimed,
  the parked-conn poller, the listen fds whose acceptor has left, and the TLS
  context. Each step is once-only per resource (fd-down!, claim-close!,
  fd-release!, cas!), so passes may overlap and repeat. A step that another
  pass is inside is left to it, with two waits: a conn that another caller is
  shutting down, whose section the pass waits out (await-down!), so a pass
  never finishes with a conn it saw still in service; and a conn this pass
  owns, whose release waits for such a section (fd-release!). Returns the
  throwables it caught, each already reported (run-step!)."
  [server]
  (let [{:keys [listeners fault!]} (:stop server)
        conns  (:conns server)
        caught (atom [])
        step!  #(run-step! caught fault! %)]
    (when-let [sweep (:sweep server)] (reset! sweep true))
    ;; close the work channel first: idle workers leave their take loop, and
    ;; no new put can hand over a conn the sweep below has already shut down.
    ;; A put already parked on it is NOT failed by the close — core.async keeps
    ;; it until a take consumes it — so with every worker busy the acceptor, or
    ;; the poller handing a parked conn back, would stay parked in >!! for as
    ;; long as a handler runs, and an acceptor that cannot leave cannot free its
    ;; listen fd. Taking those puts here answers them: the conn each carried is
    ;; still nobody's, or the parked set's to re-adopt, and the claim below
    ;; releases it.
    (when-let [work (:work server)]
      (step! #(do (async/close! work)
                  (while (async/poll! work)))))
    ;; every listen fd (RFC-0016: one per family) is shut down, so on Linux
    ;; every acceptor wakes at once
    (doseq [l listeners] (step! #(listener-down! l)))
    ;; take every live conn out of service first: shutdown makes each pending
    ;; and subsequent read answer EOF, so the worker or fiber holding it
    ;; unwinds and releases its own fd. Nothing here frees an fd NUMBER that
    ;; somebody else may still syscall on.
    (doseq [e @conns] (step! #(conn-down! e)))
    ;; then release the ones nobody ever claimed: a conn still sitting in the
    ;; work channel, or one whose fiber was never scheduled, has no finally to
    ;; run for it. Whoever wins the claim owns the close, so this cannot race
    ;; a worker that took the same conn.
    (doseq [e @conns]
      (step! #(when (claim-close! e) (conn-release! conns e (:stats server)))))
    ;; the parked-conn poller (RFC-0017) owns whatever is still parked and
    ;; releases it on its way out, now that running? is false and every conn is
    ;; shut down; the wake makes it look now rather than at its slice's end
    (when-let [parked (:parked server)] (step! #(wake-poller! parked)))
    ;; an acceptor that left before teardown was asked for did not free its
    ;; listen fd; one that leaves after it frees its own
    (doseq [l listeners] (step! #(listener-release! l)))
    ;; last, so that nothing above waits behind it: a conn another caller was
    ;; still shutting down when the sweep passed it is out of service before
    ;; this pass ends
    (doseq [e @conns] (step! #(await-down! e)))
    (step! #(free-tls! server))
    @caught))

(defn- conn-out-of-service? [entry]
  (contains? out-of-service @(:fd entry)))

(defn- stopped?
  "True once nothing of the server is left in service: every listen fd is
  released, so its port can be bound again without :reuse-port and its
  acceptor has left, so no accept can still race in; no conn the acceptors
  took after the stop failed to close (:strays); and every connection they
  registered is shut down. A connection's owner may still be unwinding — a
  handler that never returns keeps its fd — but the socket no longer reaches
  the peer. Read off the fd states, which only the code that made the syscall
  sets, after it returns — never off a flag that a caller raised first.

  With a deadline (System/nanoTime), a scan of the live set that reaches it
  stops and answers false: a large set cannot hold force-stop!'s caller past
  its budget."
  ([server] (stopped? server nil))
  ([server deadline]
   (let [{:keys [listeners strays]} (:stop server)]
     (and (every? #(identical? :released @(:state %)) listeners)
          (zero? @strays)
          (reduce (fn [_ e]
                    (if (and (or (nil? deadline) (< (System/nanoTime) deadline))
                             (conn-out-of-service? e))
                      true
                      (reduced false)))
                  true
                  @(:conns server))))))

(defn- teardown-failure
  "An ex-info naming what a stop could not finish because a syscall failed —
  a listen fd whose close failed (:failed or :failed-unshut), a conn taken
  after the stop whose close failed (:strays), a live conn whose owner's close
  failed (:failed, or :failed-unshut when its shutdown failed too) — or nil.
  Each failure was already reported as a fault where it happened, on
  whichever thread met it; this is how a stop-server caller hears of one it
  did not meet itself."
  [server]
  (let [{:keys [listeners strays]} (:stop server)
        failed? #(contains? #{:failed :failed-unshut} %)
        lfds    (filterv #(failed? @(:state %)) listeners)
        conns   (filterv #(failed? @(:fd %)) @(:conns server))]
    (when (or (seq lfds) (pos? @strays) (seq conns))
      (ex-info "stop-server: a socket could not be closed"
               {:type :ring-chez/teardown
                :listen-fds (mapv :fd lfds)
                :strays @strays
                :conns (mapv :conn conns)}))))

(defn stop-server
  "Stop the server: stop accepting, wait for in-flight requests to finish,
  then take every connection out of service and close the listen sockets.
  Returns nil, or throws the first fault the teardown met after carrying on
  past it — or, for a failure another thread met (a listen fd or a conn whose
  close failed, a stray conn), a :ring-chez/teardown ex-info
  (teardown-failure).

  The drain is Igropyr's http-shutdown!: stop accepting, then let whatever is
  already running answer, rather than cutting a response off mid-write. It is
  bounded by :drain-timeout-ms (default 5000) so a handler that never returns
  cannot stop this returning either, and it ends at once when force-stop! is
  called meanwhile.

  Then every live connection is shut down, on both strategies: stopped has to
  mean stopped. A keep-alive connection opened before the stop would
  otherwise keep being served on the threads strategy — closing only the
  listen fd leaves a worker on it until the peer goes away or
  :keep-alive-timeout-ms fires (RFC-0008). The drain runs first, so what the
  sweep shuts down is always a connection between requests, never a response
  mid-write.

  The sweep shuts down rather than closes: shutdown ends the connection at
  once but keeps the fd NUMBER reserved, and only the worker or fiber holding
  it frees that (conn-down!). A stop releases just the conns nobody ever
  claimed. An owner may therefore still be unwinding when this returns; it is
  reading EOF by then, and holding an fd a moment longer is much cheaper than
  handing its number to another socket while somebody still has it.

  Fiber strategy: the same sweep also forgets each fd — jolt.io-poller is
  process-global and never stops, so a parked fiber is released only by
  forget! resuming it (the woken read sees EOF).

  The listen fd's NUMBER is freed only after its acceptor thread has exited.
  It used to be closed before the acceptor was known to be done with it, and
  an acceptor that had handed a connection off and not yet re-entered accept()
  — a preemption or a collection is enough — then called accept() on a number
  the next run-server's socket() had already taken as its own listener. It won
  that listener's first connection, read its own running? as false and closed
  the fd unread: the client saw EOF with no header. So the socket is ended in
  place, the acceptor frees the number on its way out (acceptor-exited!), and
  this waits for that, bounded by :drain-timeout-ms: the port is free when it
  returns unless an acceptor outlived the bound, and then it is freed when
  that acceptor leaves.

  Nothing has to wake the acceptor: it never blocks in accept(), only in a
  poll slice of accept-poll-ms, and leaves at the end of the slice once
  running? is false. shutdown(SHUT_RDWR) on the listener first ends it sooner
  where the platform allows — on Linux it wakes the poll and stops new
  connections queueing; macOS and Windows answer ENOTCONN and wait out the
  slice. This replaced a dup2(/dev/null) over the listen fd, which was the
  only way to wake a blocked accept() on macOS without freeing the number,
  and which Windows has no equivalent of.

  Every stop of a server, this or force-stop!, shares one teardown: a stop
  that runs beside or after another carries on what the other began and
  repeats none of it, so stopping twice closes nothing twice. A conn that
  another stop is in the middle of shutting down is waited for (await-down!):
  this returns only once every conn it found is out of service."
  ([server] (stop-server server nil))
  ([server {:keys [drain-timeout-ms] :or {drain-timeout-ms 5000}}]
   ;; stop accepting first, so the drain below is over a set that only shrinks
   (reset! (:running server) false)
   (drain! server drain-timeout-ms)
   (request-teardown! server)
   (let [caught (atom (teardown-pass! server))
         {:keys [listeners fault!]} (:stop server)]
     ;; the parked-conn poller (RFC-0017) releases whatever is still parked on
     ;; its way out. Bounded like the acceptor wait below; on timeout the
     ;; thread is left running rather than interrupted — it holds conns, and
     ;; only it can release them correctly.
     (when-let [poller (:poller server)]
       ;; the poller is an async/thread, so its channel closes when its body
       ;; returns; a take against a timeout is the bounded wait (deref with a
       ;; timeout needs a Future, which this is not)
       (async/alts!! [poller (async/timeout drain-timeout-ms)] nil))
     ;; each acceptor leaves within one poll slice and frees its listen fd as
     ;; it goes, so the wait is bounded by that plus scheduling; the timeout
     ;; guards against a runtime fault, and is one deadline for all of them
     ;; rather than one each. An acceptor still alive past it may yet syscall
     ;; on the number, so its fd stays open — the safe side of the race — until
     ;; the acceptor does leave.
     (let [deadline (+ (mono-ms) drain-timeout-ms)]
       (doseq [a (:acceptors server)]
         (deref a (max 0 (- deadline (mono-ms))) nil))
       ;; an acceptor that left while another stop was shutting its fd, or
       ;; whose own release threw, left the release to whoever comes next
       (doseq [l listeners] (run-step! caught fault! #(listener-release! l)))
       ;; and one that another stop is closing right now is a syscall away
       (loop []
        (when (and (some #(contains? #{:releasing :closing :closing-unshut} @(:state %))
                         listeners)
                    (< (mono-ms) deadline))
           (Thread/sleep 1)
           (recur))))
     (when-let [t (or (first @caught) (teardown-failure server))] (throw t))
     nil)))

(defn force-stop!
  "Stop the server now, within one time budget, without waiting for the
  requests in flight. Returns :stopped once nothing of the server is in
  service — every listen socket is closed, so the port can be bound again
  without :reuse-port; every acceptor has left, so no accept can still race
  in; every connection is shut down — or :incomplete when that cannot be
  confirmed within :timeout-ms. A fault in the teardown does not throw: it is
  counted in server-stats as kind :stop, and a socket it leaves uncertain
  keeps the answer :incomplete.

    :timeout-ms  a nonnegative integer, default 5000 (stop-server's drain
                 default): one budget on the monotonic clock for the whole
                 call, not one per socket or thread. 0 starts the teardown
                 and answers where it stands, without waiting.

  It skips the drain, including one that a stop-server call is already
  waiting in: that call stops waiting, finds the teardown done or under way,
  and returns as it would have. A handler that is still running is neither
  interrupted nor waited for. Its connection is shut down, so it can no
  longer reach its client, and its worker or fiber frees the fd when the
  handler returns.

  :incomplete cancels nothing. The teardown stays asked for and finishes as
  soon as whatever held it can move on — an acceptor that was not scheduled,
  a shutdown that another caller had begun — and a later call answers
  :stopped. Only this call waits on the budget; the teardown itself runs on
  its own thread, so neither a stop-server caller, a handler, a blocked
  channel handoff nor a lock can hold this call past it.

  Shutdown is not release. A connection is out of service once it is shut
  down, but its fd NUMBER stays allocated until its owner — the worker or
  fiber serving it — frees it, so (:connections (server-stats server)) can
  stay above zero after :stopped while owners unwind, and a handler that
  never returns keeps its fd for as long as it runs. See stop-server."
  ([server] (force-stop! server nil))
  ([server {:keys [timeout-ms] :or {timeout-ms 5000}}]
   (when-not (and (int? timeout-ms) (not (neg? timeout-ms)))
     (throw (ex-info "force-stop!: :timeout-ms must be a nonnegative integer"
                     {:key :timeout-ms :given timeout-ms})))
   ;; nanoseconds, so the budget is not cut short by up to a millisecond of
   ;; rounding; capped (at ~31 years) so the sum cannot overflow
   (let [deadline (+ (System/nanoTime) (* (min timeout-ms 1000000000000) 1000000))]
     (reset! (get-in server [:stop :force?]) true)
     (request-teardown! server)
     (async/thread (teardown-pass! server))
     ;; :stopped only for a check that ends inside the budget, and no check
     ;; runs past it: one that wakes too late does not scan, and a scan that
     ;; reaches the deadline stops there. A zero budget gets one whole check.
     (loop []
       (let [done? (if (zero? timeout-ms)
                     (stopped? server)
                     (and (< (System/nanoTime) deadline) (stopped? server deadline)))
             left  (- deadline (System/nanoTime))]
         (cond
           (and done? (or (pos? left) (zero? timeout-ms))) :stopped
           (not (pos? left)) :incomplete
           :else (do (Thread/sleep (min 5 (inc (quot left 1000000)))) (recur))))))))
