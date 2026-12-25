(ns ring-chez.websocket
  "RFC 6455 codec and session primitives, ported from Igropyr's
   `websocket.sc`: the SHA-1 + base64 handshake key, frame encode/decode
   (masking, fragmentation, ping/pong, close), and a session object owned by
   one connection.

       (ws/recv! session)        ; blocks -> {:type :text|:binary|:close ...}
       (ws/send! session \"hi\")
       (ws/send-binary! session bs)
       (ws/close! session)       ; idempotent

   recv! answers pings, reassembles fragments, and fails the connection with
   the RFC's status codes (1002 protocol error, 1007 invalid UTF-8, 1009
   message too big) rather than handing a malformed message to the caller.

   A session is also a ring.websocket.protocols Socket and AsyncSocket, so
   ring.websocket's send, ping, pong, close and open? work on it, and
   run-listener! drives a Ring 1.11 Listener over one."
  (:require [jolt.ffi :as ffi]
            [jolt.socket.native :as native]
            [ring.websocket.protocols :as p]
            [ring-chez.cas :refer [cas!]]
            [ring-chez.socket :as socket])
  (:import (java.nio ByteBuffer)))

;; Igropyr's caps (websocket.sc:26-28). A declared length is never a memory
;; reservation: a frame past max-frame is refused from its header alone, and a
;; message is bounded across fragments too, so neither a single huge frame nor
;; an endless run of small ones can grow the session buffer without limit.
(def ^:const max-frame 1048576)     ; single frame payload cap
(def ^:const max-message 8388608)   ; reassembled multi-frame message cap
(def ^:const max-fragments 16384)   ; bound per-frame allocation overhead


;; --- base64 ------------------------------------------------------------------

(def ^:private b64-alphabet
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/")

(defn- base64-encode
  "byte seq (unsigned ints) -> base64 string with padding."
  [bs]
  (let [n (count bs)
        full (quot n 3)
        sb (StringBuilder.)]
    (dotimes [i full]
      (let [j (* i 3)
            b0 (nth bs j) b1 (nth bs (inc j)) b2 (nth bs (+ j 2))
            triple (+ (bit-shift-left b0 16) (bit-shift-left b1 8) b2)]
        (doto sb
          (.append (nth b64-alphabet (bit-shift-right triple 18)))
          (.append (nth b64-alphabet (bit-and 0x3f (bit-shift-right triple 12))))
          (.append (nth b64-alphabet (bit-and 0x3f (bit-shift-right triple 6))))
          (.append (nth b64-alphabet (bit-and 0x3f triple))))))
    (case (rem n 3)
      1 (let [b0 (last bs)
              pair (bit-shift-left b0 8)]
          (doto sb
            (.append (nth b64-alphabet (bit-shift-right pair 10)))
            (.append (nth b64-alphabet (bit-and 0x3f (bit-shift-right pair 4))))
            (.append "==")))
      2 (let [b0 (nth bs (- n 2)) b1 (nth bs (dec n))
              triple (+ (bit-shift-left b0 16) (bit-shift-left b1 8))]
          (doto sb
            (.append (nth b64-alphabet (bit-shift-right triple 18)))
            (.append (nth b64-alphabet (bit-and 0x3f (bit-shift-right triple 12))))
            (.append (nth b64-alphabet (bit-and 0x3f (bit-shift-right triple 6))))
            (.append \=)))
      sb)
    (.toString sb)))

(defn- b64-value [c]
  (let [i (.indexOf ^String b64-alphabet (int c))]
    (when-not (neg? i) i)))

(defn- base64-decoded-length
  "How many octets a base64 string decodes to, or nil if it is not valid
  base64. Only the length is wanted (Igropyr ws-valid-client-key?), so the
  octets themselves are never built."
  [s]
  (let [s (str s)
        n (count s)]
    (when (and (pos? n) (zero? (rem n 4)))
      (let [pad (cond (.endsWith s "==") 2 (.endsWith s "=") 1 :else 0)
            body (subs s 0 (- n pad))]
        (when (every? b64-value body)
          (- (* 3 (quot n 4)) pad))))))

;; --- SHA-1 ---------------------------------------------------------------------
;; RFC 3174, here and not through jolt.crypto: the handshake is its only use, on
;; 60 bytes, and jolt.crypto is OpenSSL. Requiring it made every server open
;; OpenSSL at startup, and fail to start on a host without it, TLS or not.

(defn- rotl32 [x n]
  (bit-and 0xffffffff (bit-or (bit-shift-left x n) (unsigned-bit-shift-right x (- 32 n)))))

(defn- sha1-block
  "Fold one 64-byte block, a vector of unsigned bytes, into state H."
  [h blk]
  (let [w (long-array 80)]
    (dotimes [i 16]
      (let [j (* 4 i)]
        (aset w i (bit-or (bit-shift-left (nth blk j) 24) (bit-shift-left (nth blk (+ j 1)) 16)
                          (bit-shift-left (nth blk (+ j 2)) 8) (nth blk (+ j 3))))))
    (loop [i 16]
      (when (< i 80)
        (aset w i (rotl32 (bit-xor (aget w (- i 3)) (aget w (- i 8))
                                   (aget w (- i 14)) (aget w (- i 16))) 1))
        (recur (inc i))))
    (loop [i 0, a (h 0), b (h 1), c (h 2), d (h 3), e (h 4)]
      (if (< i 80)
        (let [f (cond (< i 20) (bit-or (bit-and b c) (bit-and (bit-xor b 0xffffffff) d))
                      (< i 40) (bit-xor b c d)
                      (< i 60) (bit-or (bit-and b c) (bit-and b d) (bit-and c d))
                      :else    (bit-xor b c d))
              k (cond (< i 20) 0x5A827999 (< i 40) 0x6ED9EBA1 (< i 60) 0x8F1BBCDC :else 0xCA62C1D6)
              t (bit-and 0xffffffff (+ (rotl32 a 5) f e k (aget w i)))]
          (recur (inc i) t a (rotl32 b 30) c d))
        (mapv #(bit-and 0xffffffff (+ %1 %2)) h [a b c d e])))))

(defn- sha1
  "SHA-1 of a byte array, as a seq of 20 unsigned bytes."
  [^bytes bs]
  (let [n (alength bs)
        msg (-> (into [] (map #(bit-and 0xff (long %))) bs)
                (conj 0x80)
                (into (repeat (mod (- 55 n) 64) 0))
                (into (map #(bit-and 0xff (unsigned-bit-shift-right (* 8 n) %)))
                      [56 48 40 32 24 16 8 0]))
        h (reduce (fn [h off] (sha1-block h (subvec msg off (+ off 64))))
                  [0x67452301 0xEFCDAB89 0x98BADCFE 0x10325476 0xC3D2E1F0]
                  (range 0 (count msg) 64))]
    (mapcat (fn [x] (map #(bit-and 0xff (unsigned-bit-shift-right x %)) [24 16 8 0])) h)))

;; --- handshake ----------------------------------------------------------------

(def ^:private guid "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")

(defn accept-token
  "RFC 6455 §4.2.2: base64(SHA1(key + GUID))."
  [ws-key]
  (base64-encode (vec (sha1 (.getBytes (str ws-key guid) "UTF-8")))))

(defn valid-client-key?
  "RFC 6455 §4.1: Sec-WebSocket-Key is a base64-encoded 16-byte nonce.
  Anything else is not an opening handshake (Igropyr ws-valid-client-key?)."
  [k]
  (= 16 (base64-decoded-length k)))

;; --- frame codec ---------------------------------------------------------------

(defn encode-frame
  "Server->client frame, FIN set and unmasked (only clients mask). All three
  length encodings: 7-bit, 16-bit, and the 64-bit form — without which a
  payload of 65536 or more built a 16-bit header out of a byte that does not
  fit in one, and the write failed outright."
  ^bytes [op ^bytes payload]
  (let [n (alength payload)
        hlen (cond (< n 126) 2 (< n 65536) 4 :else 10)
        out (byte-array (+ hlen n))]
    (aset-byte out 0 (unchecked-byte (bit-or 0x80 op)))
    (cond
      (< n 126) (aset-byte out 1 (unchecked-byte n))
      (< n 65536) (do (aset-byte out 1 (unchecked-byte 126))
                      (aset-byte out 2 (unchecked-byte (bit-shift-right n 8)))
                      (aset-byte out 3 (unchecked-byte (bit-and 0xff n))))
      :else (do (aset-byte out 1 (unchecked-byte 127))
                (dotimes [i 8]
                  (aset-byte out (+ 2 i)
                             (unchecked-byte (bit-and 0xff (bit-shift-right n (* 8 (- 7 i)))))))))
    (System/arraycopy payload 0 out hlen n)
    out))

(defn- u8 [^bytes bs i] (bit-and 0xff (aget bs i)))

(defn- frame-length
  "The declared payload length and how many bytes encoded it, or nil when the
  header is not all here yet. The 64-bit form uses promoting arithmetic on
  purpose: an absurd declared size must become a bignum and be rejected by the
  max-frame check, not silently wrap a long."
  [^bytes bs start have len7]
  (cond
    (= len7 126) (when (>= have 4)
                   [(+ (bit-shift-left (u8 bs (+ start 2)) 8) (u8 bs (+ start 3))) 2])
    (= len7 127) (when (>= have 10)
                   [(loop [i 0, v 0] (if (= i 8) v (recur (inc i) (+' (*' v 256) (u8 bs (+ start 2 i))))))
                    8])
    :else [len7 0]))

(defn decode-frame
  "One frame out of bs[start,limit), payload unmasked. expect-masked? is the
  peer's role requirement — a server requires client frames masked (RFC 6455
  §5.1). Returns {:fin? :op :payload :end} (end absolute, like start), or
  :more / :bad / :too-large.

  Every check here is fatal to the connection rather than skippable: masking
  must match the role, RSV bits must be zero (no extension was negotiated),
  the opcode must be one of the six defined, a control frame must be final and
  at most 125 bytes, the extended lengths must use their minimal encoding and
  the 64-bit form must not set its sign bit, and a close payload is never
  exactly one byte (reading a code out of it would index past the end)."
  [^bytes bs start limit expect-masked?]
  (let [have (- limit start)]
    (if (< have 2)
      :more
      (let [b0 (u8 bs start)
            b1 (u8 bs (+ start 1))
            fin? (pos? (bit-and 0x80 b0))
            rsv (bit-and 0x70 b0)
            op (bit-and 0x0f b0)
            masked? (pos? (bit-and 0x80 b1))
            len7 (bit-and 0x7f b1)
            control? (>= op 8)]
        (cond
          (not= masked? (boolean expect-masked?)) :bad
          (not (zero? rsv)) :bad
          (not (contains? #{0 1 2 8 9 10} op)) :bad
          (and control? (or (not fin?) (> len7 125))) :bad
          :else
          (if-let [[plen lenbytes] (frame-length bs start have len7)]
            (cond
              (and (= len7 126) (< plen 126)) :bad
              (and (= len7 127) (or (< plen 65536) (> (u8 bs (+ start 2)) 127))) :bad
              (and (= op 8) (= plen 1)) :bad
              (> plen max-frame) :too-large
              :else
              (let [mask-off (+ start 2 lenbytes)
                    data-off (+ mask-off (if masked? 4 0))
                    end (+ data-off plen)]
                (if (< limit end)
                  :more
                  (let [payload (java.util.Arrays/copyOfRange bs data-off end)]
                    (when masked?
                      ;; per byte of every client frame, so it stays a plain
                      ;; xor against (bit-and i 3) rather than a mod
                      (dotimes [i plen]
                        (aset-byte payload i
                                   (unchecked-byte (bit-xor (u8 payload i)
                                                            (u8 bs (+ mask-off (bit-and i 3))))))))
                    {:fin? fin? :op op :payload payload :end end}))))
            :more))))))

;; --- strict UTF-8 (RFC 3629) ----------------------------------------------------

(defn- cont? [^bytes bs i] (= 0x80 (bit-and 0xc0 (u8 bs i))))

(defn valid-utf8?
  "Rejects overlong encodings, surrogates and code points above U+10FFFF.
  String. substitutes U+FFFD instead of failing, so a text message has to be
  validated here to honour RFC 6455's 1007 requirement (Igropyr valid-utf8?)."
  [^bytes bs]
  (let [n (alength bs)]
    (loop [i 0]
      (if (>= i n)
        true
        (let [b (u8 bs i)]
          (cond
            (< b 0x80) (recur (inc i))                    ; ASCII
            (< b 0xc2) false                              ; stray cont / overlong
            (< b 0xe0) (and (< (+ i 1) n) (cont? bs (+ i 1))
                            (recur (+ i 2)))
            (< b 0xf0) (and (< (+ i 2) n) (cont? bs (+ i 1)) (cont? bs (+ i 2))
                            (let [b1 (u8 bs (+ i 1))]
                              (cond (= b 0xe0) (>= b1 0xa0)     ; no overlong
                                    (= b 0xed) (<= b1 0x9f)     ; no surrogate
                                    :else true))
                            (recur (+ i 3)))
            (< b 0xf5) (and (< (+ i 3) n) (cont? bs (+ i 1))
                            (cont? bs (+ i 2)) (cont? bs (+ i 3))
                            (let [b1 (u8 bs (+ i 1))]
                              (cond (= b 0xf0) (>= b1 0x90)     ; no overlong
                                    (= b 0xf4) (<= b1 0x8f)     ; <= U+10FFFF
                                    :else true))
                            (recur (+ i 4)))
            :else false))))))

;; --- session -------------------------------------------------------------------
;; TCP delivers whatever arrived, not what was asked for, so reads go through a
;; per-session buffer. Consuming a frame is an offset bump, not a copy of
;; everything behind it — the old vector-of-boxed-Longs buffer paid O(n) per
;; frame and ~16-48 bytes per wire byte.

(def ^:private empty-bytes (byte-array 0))

(defn- ib-fill!
  "Append the n octets at the native pointer p, reading straight into the
  session buffer."
  [ibuf p n]
  (swap! ibuf
         (fn [{:keys [^bytes bs start end]}]
           (if (<= (+ end n) (alength bs))
             (do (ffi/read-into! p :byte bs 0 end n)
                 {:bs bs :start start :end (+ end n)})
             (let [used (- end start)
                   need (+ used n)
                   ;; System/arraycopy is memmove-safe, so compacting in
                   ;; place is fine when the array is already big enough
                   ^bytes out (if (<= need (alength bs)) bs (byte-array (max 4096 (* 2 need))))]
               (System/arraycopy bs start out 0 used)
               (ffi/read-into! p :byte out 0 used n)
               {:bs out :start 0 :end need})))))

(defn- ib-consume! [ibuf k]
  (swap! ibuf (fn [{:keys [bs start end]}]
                (let [start (+ start k)]
                  (if (= start end) {:bs bs :start 0 :end 0}
                      {:bs bs :start start :end end})))))

(defrecord Session [fd buf closed?])

(defn make-session
  "A session over conn. leftover is whatever the handshake read overshot into:
  a client may pipeline its first frames in the same segment as the upgrade
  request, and dropping those bytes left the session parked forever on a
  message it had already been handed.

  io is how the session reaches the peer when that isn't the bare socket:
  {:read! (fn [buf]) :write! (fn [p n])}, the recv and send contracts over a native
  buffer. TLS is what uses it."
  ([fd] (make-session fd empty-bytes))
  ([fd leftover] (make-session fd leftover nil))
  ([fd ^bytes leftover io]
   (assoc
    (->Session fd
              (atom (if (pos? (alength leftover))
                      {:bs leftover :start 0 :end (alength leftover)}
                      {:bs (byte-array 4096) :start 0 :end 0}))
              (atom false))
    :io io
    :send-lock (Object.)
    ;; [code reason] of the close frame this side sent, once it has
    :closed-with (atom nil))))

(defn- send-bytes
  "Raw octets to the peer; true on success, false once the peer is gone. One at a
  time: any thread may send on a session, and a send that came back short would
  otherwise have another thread's frame written into the middle of its own."
  [session ^bytes bs]
  (let [n (alength bs)
        fd (:fd session)
        write! (:write! (:io session))
        buf (ffi/alloc (max 1 n))]
    (try
      (ffi/write-array buf bs)
      (locking (:send-lock session)
        (if write!
          (write! buf n)
          (loop [off 0]
            (if (< off n)
              (let [[sent e] (native/c-send fd (+ buf off) (- n off) native/msg-nosignal)]
                (cond
                  (pos? sent) (recur (+ off sent))
                  (and (neg? sent) (native/eintr? e)) (recur off)
                  :else false))
              true))))
      (finally (ffi/free buf)))))

(defn- send-frame! [session op ^bytes payload]
  (and (not @(:closed? session))
       (send-bytes session (encode-frame op payload))))

(defn send!
  "Send a text frame. Returns false when the peer is gone."
  [session s]
  (send-frame! session 0x1 (.getBytes ^String (str s) "UTF-8")))

(defn- ->bytes ^bytes [bs]
  (cond
    (bytes? bs) bs
    (string? bs) (.getBytes ^String bs "UTF-8")
    :else (byte-array (map unchecked-byte bs))))

(defn send-binary!
  "Send a binary frame. bs is a byte array (a seq of octets is accepted too)."
  [session bs]
  (send-frame! session 0x2 (->bytes bs)))

(defn- valid-close-code?
  "Codes a peer may legitimately send (RFC 6455 §7.4.1): 1000-1003, 1007-1011,
  1012-1014, and the private range 3000-4999. 1004/1005/1006 are reserved and
  never appear on the wire; below 1000 and 1015..2999 are unassigned."
  [c]
  (or (<= 1000 c 1003) (<= 1007 c 1011) (<= 1012 c 1014) (<= 3000 c 4999)))

(defn- close-payload
  "A close frame's body: the status code, big-endian, then the reason as
  UTF-8 (RFC 6455 §5.5.1). A control frame carries at most 125 octets, so the
  reason at most 123. Throws IllegalArgumentException for a code no peer may
  see or a reason too long."
  ^bytes [code reason]
  (when-not (and (integer? code) (valid-close-code? code))
    (throw (IllegalArgumentException. (str "not a close code a peer may receive: " code))))
  (let [^bytes r (.getBytes ^String (str reason) "UTF-8")
        n (alength r)]
    (when (> n 123)
      (throw (IllegalArgumentException. (str "close reason is " n " bytes; at most 123"))))
    (let [out (byte-array (+ 2 n))]
      (aset-byte out 0 (unchecked-byte (bit-shift-right code 8)))
      (aset-byte out 1 (unchecked-byte (bit-and 0xff code)))
      (System/arraycopy r 0 out 2 n)
      out)))

(defn close!
  "Send a close frame: with no status, or with status code and an optional
  reason (at most 123 UTF-8 bytes), which a browser reports as the
  CloseEvent's code and reason. Idempotent: only the first close is sent.
  A code a peer may not receive (1005, 1006, ...) or a reason too long
  throws IllegalArgumentException."
  ([session]
   (when (cas! (:closed? session) false true)
     ;; 1005: what a peer reports for a close that carried no status
     (some-> (:closed-with session) (reset! [1005 ""]))
     (send-bytes session (encode-frame 0x8 empty-bytes)))
   true)
  ([session code] (close! session code ""))
  ([session code reason]
   (let [payload (close-payload code reason)]
     (when (cas! (:closed? session) false true)
       (some-> (:closed-with session) (reset! [code (str reason)]))
       (send-bytes session (encode-frame 0x8 payload))))
   true))

(defn- fail!
  "Close with a status code (1002 protocol error, 1007 invalid UTF-8, 1009
  message too big, or a peer's own code echoed back)."
  [session code]
  (when (cas! (:closed? session) false true)
    (some-> (:closed-with session) (reset! [code ""]))
    (send-bytes session
                (encode-frame 0x8 (byte-array [(unchecked-byte (bit-shift-right code 8))
                                               (unchecked-byte (bit-and 0xff code))]))))
  true)

(defn- fill!
  "One recv into the session buffer; false at EOF or on a read timeout.

  EINTR retries, so that this agrees with the send path below and with
  fiber-recv!: treating a signal as EOF would end a live session, and the
  adapter would close a connection whose peer is still there. Defensive
  rather than load-bearing — no signal in an ordinary run has a handler to
  interrupt this. A read timeout (EAGAIN under SO_RCVTIMEO) still ends the
  session: that is the idle peer being reaped, which is what the timeout is
  for."
  [session]
  (let [fbuf (socket/take-recv-buffer!)
        read! (:read! (:io session))]
    (try
      (loop []
        (let [[got e] (if read!
                        [(read! fbuf) nil]
                        (native/c-recv (:fd session) fbuf socket/bufsize 0))]
          (cond
            (pos? got) (do (ib-fill! (:buf session) fbuf got)
                           true)
            (and (neg? got) e (native/eintr? e)) (recur)
            :else nil)))
      (finally (socket/give-recv-buffer! fbuf)))))

(defn- next-frame!
  "Block until a whole frame is available. A frame map, or :protocol-error /
  :message-too-large / :close."
  [session]
  (loop []
    (let [{:keys [bs start end]} @(:buf session)
          r (decode-frame bs start end true)]     ; server role: client frames masked
      (cond
        (map? r) (do (ib-consume! (:buf session) (- (:end r) start)) r)
        (= :bad r) :protocol-error
        (= :too-large r) :message-too-large
        (fill! session) (recur)
        :else :close))))

(defn- closed
  "recv!'s answer once the session is over: the close code and reason, as a
  Ring listener's on-close takes them. The peer's own code when it closed;
  the code this side sent when it did (1002, 1007, 1009, or the handler's);
  1006, the RFC's abnormal closure, when the peer just vanished."
  ([session]
   (let [[code reason] (some-> (:closed-with session) deref)]
     (closed (or code 1006) (or reason ""))))
  ([code reason] {:type :close :code code :reason reason}))

(defn- fail-with! [session code]
  (fail! session code)
  (closed session))

(defn recv!
  "Blocking read of one message. Pings are answered and pongs ignored (control
  frames never surface), fragments are reassembled, and a message that breaks
  the protocol closes the connection with the RFC's status code instead of
  reaching the caller. Returns {:type :text :data s} | {:type :binary :data
  bytes} | {:type :close :code n :reason s} — :close also covers a peer close
  (echoed per RFC 6455 §5.5.1), a timeout, and a peer that vanished (1006).

  A session carrying :on-ping, a fn of the ping's payload bytes, has it called
  instead of the automatic pong; one carrying :on-pong has it called with each
  pong's payload. run-listener! sets them for a Ring listener."
  [session]
  (letfn [(deliver-msg [op parts total]
            (let [body (byte-array total)]
              (loop [ps (reverse parts), off 0]
                (when (seq ps)
                  (let [^bytes p (first ps)]
                    (System/arraycopy p 0 body off (alength p))
                    (recur (next ps) (+ off (alength p))))))
              (cond
                (= 2 op) {:type :binary :data body}
                (valid-utf8? body) {:type :text :data (String. body "UTF-8")}
                :else (fail-with! session 1007))))]
    (if @(:closed? session)
      (closed session)
      ;; op: opcode of the message in progress (nil = none); size: octets so far
      (loop [op nil, parts (), size 0, fragments 0]
        (let [f (next-frame! session)]
          (if-not (map? f)
            (case f
              :protocol-error (fail-with! session 1002)
              :message-too-large (fail-with! session 1009)
              ;; EOF or a read timeout: no close frame came. If this side had
              ;; already sent one, that close is the answer; otherwise the
              ;; peer vanished, which the RFC calls 1006
              (let [ours (some-> (:closed-with session) deref)]
                (close! session)
                (if ours (closed session) (closed 1006 ""))))
            (let [fop (:op f)
                  ^bytes payload (:payload f)
                  new-size (+ size (alength payload))]
              (cond
                ;; ping -> pong. The pong can fail (a peer that stopped
                ;; reading makes it time out); carrying on into another read
                ;; on a dead connection is how a session parks forever.
                (= 9 fop) (if-let [on-ping (:on-ping session)]
                            (do (on-ping payload)
                                (recur op parts size fragments))
                            (if (send-frame! session 0xA payload)
                              (recur op parts size fragments)
                              (closed session)))
                (= 10 fop) (do (when-let [on-pong (:on-pong session)]
                                 (on-pong payload))
                               (recur op parts size fragments))

                (= 8 fop)
                (let [n (alength payload)]
                  (if (zero? n)
                    (do (close! session) (closed 1005 ""))
                    (let [code (+ (bit-shift-left (u8 payload 0) 8) (u8 payload 1))]
                      ;; a conforming peer expects its own code back;
                      ;; answering with an empty close made every clean
                      ;; shutdown look like "no status received"
                      (if (valid-close-code? code)
                        (let [reason (java.util.Arrays/copyOfRange payload 2 n)]
                          (fail! session code)
                          (closed code (if (valid-utf8? reason) (String. reason "UTF-8") "")))
                        (fail-with! session 1002)))))

                (zero? fop)                                     ; continuation
                (cond
                  (nil? op) (fail-with! session 1002)
                  (or (> new-size max-message) (>= fragments max-fragments))
                  (fail-with! session 1009)
                  :else (let [parts (conj parts payload)]
                          (if (:fin? f)
                            (deliver-msg op parts new-size)
                            (recur op parts new-size (inc fragments)))))

                :else                                           ; text / binary
                (cond
                  ;; a new data frame while a message is still in progress
                  ;; breaks the fragmentation sequence
                  op (fail-with! session 1002)
                  (> new-size max-message) (fail-with! session 1009)
                  (:fin? f) (deliver-msg fop (list payload) new-size)
                  :else (recur fop (list payload) new-size 1))))))))))

;; --- ring.websocket.protocols ---------------------------------------------------
;; A session is a Ring Socket: ring.websocket/send, ping, pong, close and open?
;; work on it, from the listener's callbacks or from any other thread.

(defn- ->payload
  "Ring hands message and control data over as a String, a ByteBuffer, or a
  byte array. A ByteBuffer is read from its position without moving it."
  ^bytes [data]
  (cond
    (nil? data) empty-bytes
    (bytes? data) data
    (instance? ByteBuffer data) (let [bb (.duplicate ^ByteBuffer data)
                                      out (byte-array (.remaining bb))]
                                  (.get bb out)
                                  out)
    (string? data) (.getBytes ^String data "UTF-8")
    :else (throw (IllegalArgumentException.
                  (str "websocket data must be a String, ByteBuffer or byte array, not "
                       (type data))))))

(defn- control-payload
  "Ping and pong data: a control frame carries at most 125 octets."
  ^bytes [data]
  (let [bs (->payload data)]
    (when (> (alength bs) 125)
      (throw (IllegalArgumentException.
              (str "ping/pong data is " (alength bs) " bytes; at most 125"))))
    bs))

(defn- send-or-throw!
  "Ring's sends report failure by throwing, where send! answers false."
  [session op ^bytes payload]
  (when-not (send-frame! session op payload)
    (throw (java.io.IOException. (if @(:closed? session)
                                   "websocket is closed"
                                   "websocket write failed"))))
  nil)

(defn- ring-send! [session message]
  (cond
    (string? message) (send-or-throw! session 0x1 (.getBytes ^String message "UTF-8"))
    (or (instance? ByteBuffer message) (bytes? message))
    (send-or-throw! session 0x2 (->payload message))
    :else (throw (IllegalArgumentException.
                  (str "websocket message must be a String, ByteBuffer or byte array, not "
                       (type message))))))

(extend-type Session
  p/Socket
  (-open? [session] (not @(:closed? session)))
  (-send [session message] (ring-send! session message))
  (-ping [session data] (send-or-throw! session 0x9 (control-payload data)))
  (-pong [session data] (send-or-throw! session 0xA (control-payload data)))
  (-close [session code reason]
    (if code
      (close! session code (or reason ""))
      (close! session))
    nil)

  ;; Frames go out whole under the send lock, so a send is already complete
  ;; when it returns: the callback runs on the sender's thread, after it, and
  ;; sends made in order arrive in order.
  p/AsyncSocket
  (-send-async [session message succeed fail]
    (if-let [e (try (ring-send! session message) nil
                    (catch Throwable e e))]
      (fail e)
      (succeed))))

;; --- Ring listener --------------------------------------------------------------

(defn- listener-calls
  "The five Listener callbacks, plus on-ping, as fns of the session, resolved
  once per session rather than once per message. A listener is anything
  satisfying ring.websocket.protocols/Listener. ring.websocket extends that to
  maps, but only once ring-core is loaded, so a plain map is called here the
  same way it would be. :on-ping is nil when nothing listens for pings, which
  leaves recv! answering them itself, as Ring's default does."
  [l]
  (let [proto? (satisfies? p/Listener l)
        get-fn (fn [k] (when (map? l) (get l k)))
        call (fn [proto-f k]
               (if proto?
                 proto-f
                 (if-let [f (get-fn k)]
                   (fn [s & args] (apply f s args))
                   (fn [& _] nil))))]
    {:on-open    (call (fn [s] (p/on-open l s)) :on-open)
     :on-message (call (fn [s m] (p/on-message l s m)) :on-message)
     :on-pong    (call (fn [s d] (p/on-pong l s d)) :on-pong)
     :on-error   (call (fn [s e] (p/on-error l s e)) :on-error)
     :on-close   (call (fn [s c r] (p/on-close l s c r)) :on-close)
     :on-ping    (cond
                   (satisfies? p/PingListener l) (fn [s d] (p/on-ping l s d))
                   (get-fn :on-ping) (get-fn :on-ping)
                   :else nil)}))

(defn run-listener!
  "Drive a Ring 1.11 websocket listener over session until the connection
  ends: on-open, then on-message per message (a String for text, a ByteBuffer
  for binary), on-ping / on-pong per control frame, and on-close with the
  close code and reason last. A ping nobody listens for is answered with a
  pong.

  A callback that throws is handed to on-error, and the connection closes with
  1011. If on-error throws too, that is rethrown once on-close has run."
  [session listener]
  (let [{:keys [on-open on-message on-pong on-error on-close on-ping]} (listener-calls listener)
        ;; the hooks hand the listener the session they live on, so every
        ;; callback sees the one same socket
        self (volatile! nil)
        session (cond-> (assoc session :on-pong #(on-pong @self (ByteBuffer/wrap ^bytes %)))
                  on-ping (assoc :on-ping #(on-ping @self (ByteBuffer/wrap ^bytes %))))
        _ (vreset! self session)
        failed (volatile! nil)
        fail! (fn [t]
                (try (on-error session t)
                     (catch Throwable t2 (vreset! failed t2)))
                (try (close! session 1011 "") (catch Throwable _ nil))
                (closed session))
        end (try
              (on-open session)
              (loop []
                (let [m (recv! session)]
                  (case (:type m)
                    :text (do (on-message session (:data m)) (recur))
                    :binary (do (on-message session (ByteBuffer/wrap ^bytes (:data m))) (recur))
                    m)))
              (catch Throwable t (fail! t)))]
    ;; whatever ended it (the peer, the handler, an error), on-close is last
    (try (on-close session (:code end) (:reason end))
         (catch Throwable t
           (try (on-error session t) (catch Throwable t2 (vreset! failed t2)))))
    (when-let [t @failed] (throw t))
    nil))
