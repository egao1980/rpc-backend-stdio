(in-package #:rpc-backend-stdio)

;;; Newline-delimited JSON-RPC 2.0 over a pair of character streams: the
;;; process's own stdin / stdout, a child's pipes (:COMMAND), or the
;;; in-memory pipes of MAKE-STDIO-RPC-PAIR (src/pipe.lisp). One JSON value per
;;; line, UTF-8, LF; every line is written whole under the transport's write
;;; lock (0.1.2), so notifications sent from other threads never interleave
;;; with a response.
;;;
;;; 0.2.0 (contract). A transport is used either as a SERVER (RPC-SERVE) or
;;; as a CLIENT (RPC-CALL). RPC-NOTIFY works on both: a server sends its
;;; notifications with it while RPC-SERVE runs.
;;;
;;; Server (BACKEND-RPC-SERVE): read lines until EOF, then return the
;;; transport. Each line is handled before the next is read (one request at
;;; a time; a handler that must not block the reader hands work to another
;;; thread and returns). Every line gets the JSON-RPC 2.0 answer, and the
;;; loop always goes on:
;;;   not JSON                    → error -32700 "Parse error", "id": null
;;;   not an object or an array   → error -32600 "Invalid Request", "id": null
;;;   an object whose "jsonrpc" is not "2.0", or whose "method" is missing or
;;;   not a string                → error -32600 "Invalid Request", with the
;;;                                 object's "id" when it has a number or a
;;;                                 string there, else "id": null
;;;   a request (has "id")        → the HANDLER's result, or its error:
;;;                                 RPC-ERROR → its code, message and data;
;;;                                 any other ERROR → -32603 with the
;;;                                 condition's text; an "id" of null is
;;;                                 answered with "id": null
;;;   a notification (no "id")    → HANDLER called, nothing written (errors
;;;                                 are dropped)
;;;   a response (has "result" or "error", no "method")
;;;                               → ignored (a server sends no requests)
;;;   an array (a batch)          → each element as above, in order; the
;;;                                 answers that exist go out as ONE line, a
;;;                                 JSON array; a batch of notifications only
;;;                                 writes nothing; an empty array → one
;;;                                 -32600 error object (not an array)
;;;   a blank line                → ignored
;;; HANDLER is (lambda (method params)); PARAMS is the decoded "params"
;;; (an object, an array, or NIL when absent). A transport whose reader
;;; thread runs (a client) signals RPC-ERROR -32603 "the transport is a
;;; client" from RPC-SERVE.
;;;
;;; Client. A reader thread owns the input stream. It starts with the first
;;; RPC-CALL, or at once when MAKE-STDIO-RPC-TRANSPORT gets :ON-NOTIFICATION
;;; or :ON-REQUEST (so notifications that arrive before any call are not
;;; lost). It reads one line at a time and routes it:
;;;   a response ("result" or "error", and an "id")
;;;                → the RPC-CALL waiting on that id (ids are matched with
;;;                  EQUAL on the decoded value); a response nobody waits for
;;;                  is dropped
;;;   a notification ("method", no "id")
;;;                → (funcall on-notification method params) on the reader
;;;                  thread, in arrival order; dropped without a handler; an
;;;                  error in the handler is dropped and reading goes on
;;;   a request ("method" and "id"), sent by the server
;;;                → (funcall on-request method params) on the reader thread;
;;;                  its value is the result, an RPC-ERROR its error, any other
;;;                  error -32603; without ON-REQUEST → -32601 "Method not
;;;                  found". The answer is written with the write lock.
;;;   anything else (not JSON, not an object) → dropped (0.3.1: answered
;;;                when the transport has ON-REQUEST, see below)
;;; Several threads may call at once; each RPC-CALL writes its request and
;;; waits for its own id. Ids are the transport's counter (1, 2, …) unless
;;; :ID is given. An error response → RPC-ERROR with its code, message and
;;; data (as 0.1). :TIMEOUT (seconds, NIL = wait forever) → STDIO-RPC-TIMEOUT
;;; when no response came in time (a late response is dropped). When the
;;; input reaches EOF or fails, every waiting call and every later call
;;; signals RPC-ERROR -32603 "stdio RPC peer closed".
;;;
;;; :COMMAND launches the child through process-protocol on first use (as
;;; 0.1). :ERROR-OUTPUT goes to PROCESS-PROTOCOL:LAUNCH's :ERROR-OUTPUT;
;;; default :INTERACTIVE (the child's stderr is the parent's), so a chatty
;;; child never blocks on an undrained stderr pipe (0.1 left it a :STREAM
;;; nobody read). STDIO-RPC-TRANSPORT-PROCESS is the launched handle, or NIL.
;;;
;;; CLOSE-STDIO-RPC-TRANSPORT TRANSPORT &key FORCE (TIMEOUT 5): with a child,
;;; close the child's stdin first (a JSON-RPC server exits at EOF), wait up
;;; to TIMEOUT seconds for it to exit, then kill it (FORCE: at once, without
;;; the wait). The reader thread is stopped and joined. Calls still waiting
;;; get the "peer closed" RPC-ERROR. Idempotent. → TRANSPORT.
;;;
;;; 0.3.0: request dispatch (client mode). MAKE-STDIO-RPC-TRANSPORT
;;; :DISPATCH picks the thread that runs ON-REQUEST and ON-NOTIFICATION:
;;;   :READER (default, 0.2.0) → on the reader thread, as above. A handler
;;;                that calls RPC-CALL on the same transport would wait for
;;;                a response only the reader can read, so that call signals
;;;                RPC-ERROR -32603 at once instead of deadlocking.
;;;   :SERIAL     → one dispatcher thread runs every incoming request and
;;;                notification, one at a time, in arrival order. The reader
;;;                only routes, so a handler may RPC-CALL the peer and wait
;;;                (ACP: session/prompt → session/request_permission). A
;;;                request that arrives while a handler waits is queued
;;;                behind it.
;;;   :CONCURRENT → each request runs on a thread of its own, at once;
;;;                notifications run on one dispatcher thread, in arrival
;;;                order (session/update stays ordered, and a session/cancel
;;;                notification is seen while session/prompt still runs).
;;; Guarantees in every mode: notifications are handled in arrival order,
;;; one at a time; responses are routed to their calls by the reader as
;;; they arrive, whatever the handlers do; each answer is written whole
;;; under the write lock when its handler returns (under :CONCURRENT answers
;;; may go out in any order — JSON-RPC matches them by id). The 0.2.0 answer
;;; table holds: a handler's RPC-ERROR → its code, message and data, any
;;; other ERROR → -32603, no ON-REQUEST → -32601; notification handler
;;; errors are dropped.
;;; *STDIO-RPC-REQUEST-ID* is bound to the request's id while ON-REQUEST (or
;;; a server HANDLER) runs, NIL for a notification, so a layer above can map
;;; a cancel notification to the running handler.
;;; Shutdown: CLOSE-STDIO-RPC-TRANSPORT drops queued messages that have not
;;; started, makes every RPC-CALL a handler waits in signal "peer closed",
;;; and joins the dispatcher and the workers; one still running after 2 s is
;;; interrupted and unwound. At the peer's EOF the messages already read are
;;; still handled (their answers are dropped when the peer cannot read).
;;; STDIO-RPC-TRANSPORT-WAIT-CLOSED TRANSPORT &key TIMEOUT: start the reader
;;; if needed and block until the input reached EOF (or the transport was
;;; closed) and no handler runs or waits in the queue. → T, or NIL when
;;; TIMEOUT seconds passed first. An agent process's main thread waits here.
;;;
;;; 0.3.1: peer-mode errors (#14). A transport with ON-REQUEST serves, so its
;;; reader answers bad lines as the server loop does, at once, on the reader
;;; thread, under the write lock (whatever :DISPATCH says), and reads on:
;;;   not JSON                    → -32700 "Parse error", "id": null
;;;   not an object or an array   → -32600 "Invalid Request", "id": null
;;;   an invalid envelope         → -32600 with its id (number or string) or null
;;;   an array                    → each element routed as a line of its own;
;;;                                 the -32600 answers to its invalid elements
;;;                                 go out as ONE array line; an empty array →
;;;                                 one -32600 object. Requests in it are
;;;                                 answered one by one, not as a batch.
;;; Error responses carry no "method", so they are :RESPONSEs: two peers never
;;; answer each other's errors. Without ON-REQUEST bad lines are still
;;; dropped. Blank lines are ignored. A last line cut short by EOF (no LF) is
;;; never answered with -32700, by the reader or the server loop.
;;;
;;; 0.3.1: bounded close (#12). CLOSE-STDIO-RPC-TRANSPORT … &key (GRACE 3):
;;; once the child exited (or was killed), the reader gets GRACE seconds to
;;; reach EOF on the child's stdout. Another process may hold that pipe (a
;;; grandchild that inherited it); then STDIO-RPC-PIPE-HELD (a WARNING) is
;;; signalled, the stream is closed on a helper thread (closing a Windows
;;; pipe under a pending read blocks; that close is waited for 1 s at most),
;;; the reader is interrupted, and close returns. A reader that still cannot
;;; be woken is left behind; it ends when the pipe's last writer goes away.
;;;
;;; 0.3.2: every "id": null above is written as JSON null (:NULL), not false
;;; (#17). "peer closed" is STDIO-RPC-PEER-CLOSED, an RPC-ERROR -32603 with the
;;; same message, so RPC-ERROR handlers still match (#16). MAKE-STDIO-RPC-TRANSPORT
;;; and MAKE-STDIO-RPC-PAIR take :CLASS, a subclass of STDIO-RPC-TRANSPORT to
;;; instantiate (#16).
;;;
;;; 0.4.0: the :COMMAND child's environment and directory. MAKE-STDIO-RPC-TRANSPORT
;;; takes :ENV, :ENV-MODE (default :MERGE) and :DIRECTORY, passed as they are to
;;; PROCESS-PROTOCOL:LAUNCH (ENV entries are (name . value) or "NAME=VALUE"; with
;;; :MERGE they go over the inherited environment and a NIL value unsets; with
;;; :REPLACE the child gets exactly ENV). NIL (the default) leaves the child the
;;; parent's environment and working directory, as before. They mean nothing
;;; without :COMMAND (egao1980/mcp-backend-stdio#7).
;;;
;;; 0.4.1: barrier requests (egao1980/cl-stack-code#45). MAKE-STDIO-RPC-TRANSPORT
;;; takes :BARRIER-METHODS, a list of method names (strings; default NIL). Under
;;; :CONCURRENT an incoming request whose "method" is one of them is a barrier:
;;; the requests and notifications read after it are held, not dispatched,
;;; until its handler returned and its answer was written; then they are
;;; dispatched as usual, in arrival order (a held barrier holds the ones after
;;; it again). Responses are still routed as they arrive, so the barrier's
;;; handler may call the peer and wait. A peer that pipelines a handshake
;;; request ("initialize") with the requests that need it gets them handled
;;; after it, and its answer first. :SERIAL and :READER handle one message at
;;; a time in arrival order already: there the option changes nothing. Held
;;; messages count as queued: WAIT-CLOSED waits for them, CLOSE-STDIO-RPC-
;;; TRANSPORT drops them. STDIO-RPC-TRANSPORT-BARRIER-METHODS reads the list.
;;;
;;; 0.5.0: starting a client on purpose (#9, #16).
;;; START-STDIO-RPC-TRANSPORT TRANSPORT → TRANSPORT: launches the :COMMAND child
;;; now when it has not been launched (a bad command signals here, from
;;; PROCESS-PROTOCOL:LAUNCH, before any request; STDIO-RPC-TRANSPORT-PROCESS
;;; then has the handle and its pid), and starts the reader thread (and the
;;; dispatcher) unless it runs. Idempotent. A closed transport: a :COMMAND one
;;; signals STDIO-RPC-PEER-CLOSED, any other starts nothing. It makes the
;;; transport a client: RPC-SERVE refuses it afterwards.
;;; MAKE-STDIO-RPC-TRANSPORT and MAKE-STDIO-RPC-PAIR take :START-READER
;;; (default T, the 0.4.1 behaviour). NIL: the constructor starts nothing, even
;;; with ON-NOTIFICATION / ON-REQUEST, so a caller (a subclass's setup) can
;;; store the transport before any incoming message is handled; it then calls
;;; START-STDIO-RPC-TRANSPORT (or the first RPC-CALL starts the reader, as
;;; before). Messages the peer sends meanwhile wait in the pipe.
;;;
;;; Closing (#10). Close a client with CLOSE-STDIO-RPC-TRANSPORT, or let the
;;; peer close its end first. Closing the client's input stream directly while
;;; the reader thread is blocked reading it and the peer's write end is still
;;; open is not supported: on Windows CloseHandle waits for the pending read,
;;; which never ends (the caller hangs); elsewhere the close returns and the
;;; reader thread is left blocked. CLOSE-STDIO-RPC-TRANSPORT bounds every such
;;; wait (0.3.1).
;;;
;;; 0.6.2: the handlers' io syntax (#26). Handlers that run on the
;;; transport's own threads (a client's reader, the dispatcher, :CONCURRENT
;;; workers, on both sides) see the printer and reader settings (the
;;; specials WITH-STANDARD-IO-SYNTAX binds: *PACKAGE*, *PRINT-READABLY*,
;;; *READ-DEFAULT-FLOAT-FORMAT*, …) of the thread that started them:
;;; RPC-SERVE's caller, or the thread whose RPC-CALL,
;;; MAKE-STDIO-RPC-TRANSPORT or START-STDIO-RPC-TRANSPORT started a client.
;;; So every :DISPATCH behaves like a :READER server. Before, a new thread
;;; ran under the standard io syntax: ~S of a base-string printed #A(…) and
;;; an unreadable object signalled. A handler's own bindings still win.

;;; 0.7.0: limits and the shared JSON-RPC checks.
;;;
;;; :MAX-CONCURRENT (#31; MAKE-STDIO-RPC-TRANSPORT, default 32, an integer
;;; >= 1): under :CONCURRENT at most this many requests run at once, on both
;;; sides. A request read while that many run waits, in arrival order, until
;;; one finishes; notifications still go to the dispatcher at once, unless a
;;; barrier request waits (then everything read after it waits too). Waiting
;;; requests count as queued: WAIT-CLOSED waits for them,
;;; CLOSE-STDIO-RPC-TRANSPORT drops them. STDIO-RPC-TRANSPORT-MAX-CONCURRENT
;;; reads it.
;;;
;;; :MAX-LINE-BYTES (#31; default 32 MiB, NIL for no limit): a line longer
;;; than this many UTF-8 octets is not read whole. As soon as it passes the
;;; limit a serving side (the server loop, a peer with ON-REQUEST, a
;;; dispatched RPC-SERVE) answers -32700 "parse error: line longer than N
;;; octets" with "id": null; a plain client drops it. Its rest is read and
;;; thrown away up to the next LF, and reading goes on.
;;; STDIO-RPC-TRANSPORT-MAX-LINE-BYTES reads it.
;;;
;;; :COMMAND (#32): the first use launches the child under a lock, so calls
;;; that overlap launch it once.
;;;
;;; Requests and replies (#33) go through rpc-protocol-json 0.2.0:
;;; RPC-PROTOCOL-JSON:CLASSIFY-REQUEST checks every line (batches allowed,
;;; "params" any value), RPC-PROTOCOL-JSON:RESPONSE-RESULT reads a reply, and
;;; RPC-PROTOCOL-JSON:ENCODE-CONDITION-RESPONSE answers a handler's condition.
;;; This changes the 0.2.0 tables above in three places: an error's message
;;; is rpc-protocol-json's ("parse error", "invalid request: ..."); an "id"
;;; must be a string, an integer or null (a float or an object is -32600);
;;; and a handler condition that is not an RPC-ERROR answers -32603
;;; "internal error", its text only when
;;; RPC-PROTOCOL-JSON:*EXPOSE-INTERNAL-ERRORS* is true. A response ("result"
;;; or "error", no "method") is still recognised here and routed to its call
;;; (or ignored by a server).

;;; 0.9.0. RPC-SERVE :READER owns INPUT while it runs: RPC-CALL signals at
;;; once from every thread and WAIT-CLOSED starts no reader (#40). The thread
;;; that served is the caller's again once INPUT ended; close neither waits for
;;; it nor interrupts it, and a handler may close its own transport (#41). A
;;; peer that is gone: RPC-NOTIFY signals STDIO-RPC-PEER-CLOSED, a server drops
;;; the answer (#42). What neither side would see leaves a log line, never with
;;; params or line text (#44).

(defparameter +default-max-line-bytes+ (* 32 1024 1024)
  "0.7.0 (#31): the default :MAX-LINE-BYTES.")

(defclass stdio-rpc-transport (rpc-protocol:rpc-transport)
  ((input :initarg :input :initform nil :accessor transport-input)
   (output :initarg :output :initform nil :accessor transport-output)
   (command :initarg :command :initform nil :accessor transport-command)
   (process :initform nil :accessor transport-process)
   (next-id :initform 0 :accessor transport-next-id)
   (write-lock :initform (stack-concurrency:make-lock :name "stdio-rpc write") :reader transport-write-lock
               :documentation "Held for each line written, so a notification sent from
another thread never interleaves with a response.")
   ;; 0.2.0 (given; the behaviour is the implementation's, see the header)
   (on-notification :initarg :on-notification :initform nil
                    :accessor stdio-rpc-transport-on-notification
                    :documentation "Client: (lambda (method params)) for notifications, on the reader thread.")
   (on-request :initarg :on-request :initform nil
               :accessor stdio-rpc-transport-on-request
               :documentation "Client: (lambda (method params)) → result, for requests the server sends.")
   (error-output :initarg :error-output :initform :interactive :reader transport-error-output
                 :documentation ":COMMAND: the child's stderr (PROCESS-PROTOCOL:LAUNCH :ERROR-OUTPUT).")
   ;; 0.4.0
   (env :initarg :env :initform nil :reader transport-env
        :documentation ":COMMAND: PROCESS-PROTOCOL:LAUNCH :ENV, or NIL.")
   (env-mode :initarg :env-mode :initform :merge :reader transport-env-mode
             :documentation ":COMMAND: PROCESS-PROTOCOL:LAUNCH :ENV-MODE (:MERGE or :REPLACE).")
   (directory :initarg :directory :initform nil :reader transport-directory
              :documentation ":COMMAND: the child's working directory, or NIL (the parent's).")
   (reader :initform nil :accessor transport-reader
           :documentation "The client's reader thread, or NIL.")
   (pending :initform (make-hash-table :test 'equal) :reader transport-pending
            :documentation "Client: id → the waiting call's cell.")
   (state-lock :initform (stack-concurrency:make-lock :name "stdio-rpc state") :reader transport-state-lock)
   (closed :initform nil :accessor transport-closed
           :documentation "True once the input reached EOF or the transport was closed.")
   ;; 0.2.0 (internal)
   (state-cv :initform (stack-concurrency:make-condition-variable :name "stdio-rpc state")
             :reader transport-state-cv
             :documentation "Broadcast, under STATE-LOCK, whenever a pending cell is
answered or CLOSED becomes true; RPC-CALL waits on it.")
   (closed-by-user :initform nil :accessor transport-closed-by-user
                   :documentation "True once CLOSE-STDIO-RPC-TRANSPORT ran (idempotence).")
   ;; 0.3.0 (dispatch; QUEUE, DISPATCHER, WORKERS and ACTIVE under STATE-LOCK)
   (dispatch :initarg :dispatch :initform :reader :reader stdio-rpc-transport-dispatch
             :documentation ":READER, :SERIAL or :CONCURRENT (see the header).")
   (queue :initform nil :accessor transport-queue
          :documentation "Incoming (kind . message) pairs the dispatcher has not taken, oldest first.")
   (queue-tail :initform nil :accessor transport-queue-tail)
   (dispatcher :initform nil :accessor transport-dispatcher
               :documentation "The dispatcher thread (:SERIAL, :CONCURRENT), or NIL.")
   (workers :initform '() :accessor transport-workers
            :documentation ":CONCURRENT: the request threads still running.")
   (active :initform 0 :accessor transport-active
           :documentation "Handlers running off the reader thread now.")
   ;; 0.4.1 (BARRIER-ACTIVE and HELD under STATE-LOCK)
   (barrier-methods :initarg :barrier-methods :initform nil
                    :reader stdio-rpc-transport-barrier-methods
                    :documentation "Method names whose requests are barriers (:CONCURRENT, see the header).")
   (barrier-active :initform nil :accessor transport-barrier-active
                   :documentation "True from a barrier request's dispatch until its answer was written.")
   (held :initform nil :accessor transport-held
         :documentation "(kind . message) pairs read while a barrier ran, oldest first.")
   (serving :initform nil :accessor transport-serving
            :documentation "0.9.0 (#40), under STATE-LOCK: true while RPC-SERVE :READER reads INPUT.")
   ;; 0.6.0 (#22; set while RPC-SERVE runs with :SERIAL or :CONCURRENT)
   (serve-handler :initform nil :accessor transport-serve-handler
                  :documentation "RPC-SERVE's HANDLER while a dispatched serve runs, else NIL.")
   (serve-bindings :initform nil :accessor transport-serve-bindings
                   :documentation "(symbols . values), bound around each handler run: a
dispatched serve's standard streams and io syntax (0.6.0, 0.6.2), a client's
io syntax (0.6.2), as the thread that started the transport had them.")
   (launch-lock :initform (stack-concurrency:make-lock :name "stdio-rpc launch") :reader transport-launch-lock
                :documentation "0.7.0 (#32): held while the :COMMAND child is launched.")
   (max-concurrent :initarg :max-concurrent :initform 32 :reader stdio-rpc-transport-max-concurrent
                   :documentation "0.7.0 (#31): :CONCURRENT runs at most this many requests at once.")
   (max-line-bytes :initarg :max-line-bytes :initform +default-max-line-bytes+
                   :reader stdio-rpc-transport-max-line-bytes
                   :documentation "0.7.0 (#31): the longest line read, in UTF-8 octets, or NIL.")
   (waiting :initform nil :accessor transport-waiting
            :documentation "0.7.0, under STATE-LOCK: (kind . message) pairs waiting for a
request slot (:MAX-CONCURRENT), oldest first.")
   (waiting-barrier :initform nil :accessor transport-waiting-barrier
                    :documentation "0.7.0, under STATE-LOCK: true while a barrier request is in WAITING.")))

(defvar *stdio-rpc-request-id* nil
  "The id of the request whose handler runs in this thread, NIL otherwise.")

(defvar *%after-answer* nil
  "While a request's handler runs: a list whose car is the functions to call once
the answer was written, newest first (0.10.0). NIL otherwise.")

(defparameter *inherited-io-syntax*
  '(*package* *print-array* *print-base* *print-case* *print-circle*
    *print-escape* *print-gensym* *print-length* *print-level* *print-lines*
    *print-miser-width* *print-pprint-dispatch* *print-pretty* *print-radix*
    *print-readably* *print-right-margin* *read-base* *read-default-float-format*
    *read-eval* *read-suppress* *readtable*)
  "0.6.2 (#26): the specials WITH-STANDARD-IO-SYNTAX binds. The transport's
handler threads (reader, dispatcher, request workers) see the values they had
on the thread that started them (see the header).")

(defun %capture-bindings (symbols)
  "→ (SYMBOLS . their values in this thread), for PROGV."
  (cons symbols (mapcar #'symbol-value symbols)))

(defun stdio-rpc-transport-process (transport)
  "The launched child's process handle (:COMMAND), or NIL."
  (transport-process transport))

(define-condition stdio-rpc-timeout (rpc-protocol:rpc-timeout)
  ((method :initarg :method :initform nil :reader stdio-rpc-timeout-method)
   (seconds :initarg :seconds :initform nil :reader stdio-rpc-timeout-seconds))
  (:documentation "RPC-CALL :TIMEOUT passed with no response.")
  (:report (lambda (c s)
             (format s "stdio RPC call ~s timed out after ~a s"
                     (stdio-rpc-timeout-method c) (stdio-rpc-timeout-seconds c)))))

(define-condition stdio-rpc-peer-closed (rpc-protocol:rpc-transport-error) ()
  (:documentation "0.3.2 (#16): the peer closed (EOF or a failed read / write on the
streams) or the transport was closed, so an RPC-CALL cannot be answered. An
RPC-ERROR with code -32603 and the message \"stdio RPC peer closed …\", as
before, so handlers for RPC-ERROR still match."))

(define-condition stdio-rpc-pipe-held (warning)
  ((process :initarg :process :initform nil :reader stdio-rpc-pipe-held-process)
   (seconds :initarg :seconds :initform nil :reader stdio-rpc-pipe-held-seconds))
  (:documentation "CLOSE-STDIO-RPC-TRANSPORT (0.3.1): the child's stdout did not
reach EOF within GRACE seconds of the child's exit, so another process still
holds the pipe. The stream was closed without waiting for EOF.")
  (:report (lambda (c s)
             (format s "stdio RPC: the child's stdout was still held open ~a s after the child exited (another process holds the pipe); closed without waiting for EOF"
                     (stdio-rpc-pipe-held-seconds c)))))

(defun %has-handler-p (transport)
  (or (stdio-rpc-transport-on-notification transport)
      (stdio-rpc-transport-on-request transport)))

(defun %transport-class-p (class)
  (and (or (symbolp class) (typep class 'class))
       (subtypep class 'stdio-rpc-transport)))

(defun make-stdio-rpc-transport (&key input output command (error-output :interactive)
                                   env (env-mode :merge) directory
                                   on-notification on-request (dispatch :reader)
                                   barrier-methods (class 'stdio-rpc-transport)
                                   (start-reader t) (max-concurrent 32)
                                   (max-line-bytes +default-max-line-bytes+))
  "A transport on INPUT / OUTPUT (default *STANDARD-INPUT* / *STANDARD-OUTPUT*
when used), or on the pipes of COMMAND launched on first use. ON-NOTIFICATION
or ON-REQUEST make it a client whose reader thread starts at once. DISPATCH
(0.3.0): :READER, :SERIAL or :CONCURRENT, the thread the handlers run on
(see the header). CLASS (0.3.2, #16): the class to instantiate, STDIO-RPC-TRANSPORT
or a subclass of it. ENV, ENV-MODE and DIRECTORY (0.4.0): the :COMMAND child's
environment and working directory, as PROCESS-PROTOCOL:LAUNCH takes them.
BARRIER-METHODS (0.4.1): method names whose requests are barriers under
:CONCURRENT (see the header). START-READER (0.5.0) NIL: start nothing here;
see START-STDIO-RPC-TRANSPORT. MAX-CONCURRENT and MAX-LINE-BYTES (0.7.0,
#31): see the header."
  (check-type dispatch (member :reader :serial :concurrent))
  (check-type env-mode (member :merge :replace))
  (check-type class (satisfies %transport-class-p) "STDIO-RPC-TRANSPORT or a subclass (a name or a class)")
  (check-type barrier-methods list)
  (check-type max-concurrent (integer 1))
  (check-type max-line-bytes (or null (integer 1)))
  (assert (every #'stringp barrier-methods) (barrier-methods)
          "BARRIER-METHODS must be a list of method name strings, not ~s" barrier-methods)
  (let ((transport (make-instance class
                                  :input input :output output :command command
                                  :error-output error-output :dispatch dispatch
                                  :env env :env-mode env-mode :directory directory
                                  :barrier-methods (copy-list barrier-methods)
                                  :max-concurrent max-concurrent
                                  :max-line-bytes max-line-bytes
                                  :on-notification on-notification :on-request on-request)))
    ;; With :COMMAND the child is launched on first use, and the reader
    ;; starts right after the launch (%ENSURE-IO).
    (when (and start-reader (%has-handler-p transport) (null command))
      (multiple-value-call #'%ensure-reader transport (%ensure-io transport)))
    transport))

(defun start-stdio-rpc-transport (transport)
  "Launch the :COMMAND child now and start the reader (0.5.0, #9 #16). See
the header. → TRANSPORT."
  (check-type transport stdio-rpc-transport)
  (multiple-value-call #'%ensure-reader transport (%ensure-io transport)))

(defun use-stdio-rpc-transport (&rest args &key &allow-other-keys)
  (setf rpc-protocol:*rpc-transport*
        (apply #'make-stdio-rpc-transport args)))

;;; Conditions signalled by the client.

(defun %condition-text (condition)
  (handler-case (format nil "~a: ~a" (type-of condition) condition)
    (error () (princ-to-string (type-of condition)))))

(defun %condition-type (condition)
  (princ-to-string (type-of condition)))

(defun %log (level message &rest fields)
  "0.9.0 (#44): one log-protocol line for what nobody else gets to see. FIELDS
never hold params or the text of a line. A failing log sink stops nothing."
  (handler-case (stack-log:log-record level "RPC-BACKEND-STDIO" message fields)
    (error () nil)))

(defun %message-fields (msg)
  (multiple-value-bind (id has-id) (gethash "id" msg)
    (list* :method (gethash "method" msg) (and has-id (list :id id)))))

(defun %log-handler-failure (condition msg)
  "An RPC-ERROR is an answer the handler chose, so :DEBUG. Its type and not its text,
which can hold the params (0.9.2)."
  (apply #'%log (if (typep condition 'rpc-protocol:rpc-error) :debug :error)
         "rpc handler failed"
         :condition (%condition-type condition) (%message-fields msg)))

(defun %log-refused (code)
  (%log :warn "rpc line refused" :code code))

(defun %log-child (transport message &rest fields)
  "The program and its pid; arguments may hold secrets."
  (apply #'%log :debug message
                :program (let ((command (transport-command transport)))
                           (if (consp command) (first command) "shell command"))
                :pid (ignore-errors (process-protocol:process-pid (transport-process transport)))
         fields))

(defun %peer-closed (&optional detail)
  (error 'stdio-rpc-peer-closed
         :message (format nil "stdio RPC peer closed~@[ (~a)~]" detail)
         :code rpc-protocol:+internal-error+))

;;; Streams.

(defun %ensure-io (transport)
  "→ (values input output), the streams the transport uses now. Launches
:COMMAND on first use (and starts the reader when a handler is given), under
LAUNCH-LOCK, so overlapping first calls launch it once (0.7.0, #32).
Runs in the caller's thread: *STANDARD-INPUT* / *STANDARD-OUTPUT* are
resolved here, since a new thread does not see the caller's bindings.
The defaulted standard streams are never stored in the slots, so
CLOSE-STDIO-RPC-TRANSPORT never closes them."
  (when (and (transport-command transport)
             (null (transport-process transport)))
    (stack-concurrency:with-lock ((transport-launch-lock transport))
      (when (null (transport-process transport))
        (when (transport-closed-by-user transport)
          (%peer-closed "the transport was closed"))
        (unless process-protocol:*process-backend*
          (error 'rpc-protocol:rpc-error
                 :message "*process-backend* is nil — load process-backend-uiop"
                 :code rpc-protocol:+internal-error+))
        (let ((handle (apply #'process-protocol:launch (transport-command transport)
                             :error-output (transport-error-output transport)
                             (append (when (transport-env transport)
                                       (list :env (transport-env transport)
                                             :env-mode (transport-env-mode transport)))
                                     (when (transport-directory transport)
                                       (list :directory (transport-directory transport)))))))
          ;; The streams first: a caller that sees the process sees its pipes.
          (setf (transport-input transport) (process-protocol:stdout handle)
                (transport-output transport) (process-protocol:stdin handle)
                (transport-process transport) handle)
          (%log-child transport "rpc child started")
          (when (%has-handler-p transport)
            (%ensure-reader transport (transport-input transport) (transport-output transport)))))))
  (values (or (transport-input transport) *standard-input*)
          (or (transport-output transport) *standard-output*)))

(defun %write-json-line (stream string &optional transport)
  (flet ((emit ()
           (write-string string stream)
           (write-char #\newline stream)
           (finish-output stream)))
    (if transport
        (stack-concurrency:with-lock ((transport-write-lock transport)) (emit))
        (emit))))

;;; Messages, shared by the server loop and the client's reader.

(defun %key-p (msg key)
  (nth-value 1 (gethash key msg)))

(defun %response-p (msg)
  "MSG (decoded) is a response: \"result\" or \"error\", and no \"method\". It goes
to the waiting call; RPC-PROTOCOL-JSON:CLASSIFY-REQUEST checks requests only."
  (and (hash-table-p msg)
       (or (%key-p msg "result") (%key-p msg "error"))
       (not (%key-p msg "method"))))

(defun %mark-responses (items decoded)
  "The (KIND VALUE) batch ITEMS of CLASSIFY-REQUEST, with each refused element
that DECODED (the batch, decoded) shows to be a response as (:RESPONSE message)."
  (if (and (find :error items :key #'first)
           (vectorp decoded) (not (stringp decoded))
           (= (length decoded) (length items)))
      (loop for item in items
            for msg across decoded
            collect (if (and (eq (first item) :error) (%response-p msg))
                        (list :response msg)
                        item))
      items))

(defun %classify-line (line)
  "LINE → (values KIND VALUE CODE) of RPC-PROTOCOL-JSON:CLASSIFY-REQUEST (batches,
any params), except a response: (values :RESPONSE message), or (:RESPONSE
message) as a batch item. Only a refused line is decoded a second time."
  (multiple-value-bind (kind value code) (rpc-protocol-json:classify-request line)
    (cond
      ((and (eq kind :error) (eql code rpc-protocol:+invalid-request+))
       (let ((msg (ignore-errors (rpc-protocol:decode-message line))))
         (if (%response-p msg)
             (values :response msg nil)
             (values kind value code))))
      ((and (eq kind :batch) (find :error value :key #'first))
       (values kind
               (%mark-responses value (ignore-errors (rpc-protocol:decode-message line)))
               nil))
      (t (values kind value code)))))

(defun %call-handler (handler msg)
  "HANDLER on MSG's method and params. 0.9.0 (#36): under a stack guard, so on
ABCL too a handler that exhausts the stack signals and its thread goes on."
  (stack-concurrency:call-with-stack-guard
   (lambda () (funcall handler (gethash "method" msg) (gethash "params" msg)))))

(defun %answer (handler msg)
  "Call HANDLER on the request or notification MSG. → the wire answer, or NIL
for a notification. Any SERIOUS-CONDITION (an ERROR, or 0.6.0 a
STORAGE-CONDITION such as stack or heap exhaustion) →
RPC-PROTOCOL-JSON:ENCODE-CONDITION-RESPONSE (0.7.0): an RPC-ERROR keeps its
code, message and data, anything else is -32603 \"internal error\"."
  (multiple-value-bind (id has-id) (gethash "id" msg)
    (handler-case
        (let ((result (let ((*stdio-rpc-request-id* (and has-id id)))
                        (%call-handler handler msg))))
          (and has-id (rpc-protocol:encode-response result :id id)))
      (serious-condition (c)
        (%log-handler-failure c msg)
        (and has-id (rpc-protocol-json:encode-condition-response c :id id))))))

(defun %serve-item (handler item)
  "One classified (KIND VALUE) batch item on the server. → a wire string or NIL."
  (destructuring-bind (kind value) item
    (ecase kind
      (:error (%log-refused rpc-protocol:+invalid-request+) value)
      (:response nil)
      ((:request :notification) (%answer handler value)))))

(defun %blank-line-p (line)
  (every (lambda (c) (member c '(#\Space #\Tab #\Return #\Page))) line))

(defun %serve-line (handler line &optional truncated)
  "The server's answer to one input LINE: a wire string, or NIL. TRUNCATED:
the line was cut short by EOF (0.3.1: no -32700 for it)."
  (when (%blank-line-p line)
    (return-from %serve-line nil))
  (multiple-value-bind (kind value code) (%classify-line line)
    (ecase kind
      (:error
       (%log-refused code)
       (and (not (and truncated (eql code rpc-protocol:+parse-error+))) value))
      (:response nil)
      ((:request :notification) (%answer handler value))
      (:batch
       (let ((answers (remove nil (mapcar (lambda (item) (%serve-item handler item)) value))))
         (and answers (format nil "[~{~a~^,~}]" answers)))))))

(defun %line-too-long (max-bytes)
  "0.7.0 (#31): the -32700 answer to a line longer than MAX-BYTES octets."
  (rpc-protocol:encode-error-response
   rpc-protocol:+parse-error+
   (format nil "parse error: line longer than ~d octets" max-bytes)
   :id :null))

(declaim (inline %utf-8-octets))
(defun %utf-8-octets (char)
  (let ((code (char-code char)))
    (cond ((< code #x80) 1) ((< code #x800) 2) ((< code #x10000) 3) (t 4))))

(defun %read-line-bounded (stream max-bytes)
  "0.7.0 (#31): READ-LINE of STREAM that stops at MAX-BYTES UTF-8 octets (NIL:
no limit). → (values LINE MISSING-NEWLINE-P), :EOF at end of input, or :TOO-LONG
once the line passed MAX-BYTES; its rest is then still in STREAM."
  (if (null max-bytes)
      (read-line stream nil :eof)
      (let ((buffer (make-array 160 :element-type 'character :adjustable t :fill-pointer 0))
            (octets 0))
        (loop
          (let ((c (read-char stream nil nil)))
            (cond ((null c)
                   (return (if (zerop (fill-pointer buffer))
                               :eof
                               (values (coerce buffer 'simple-string) t))))
                  ((char= c #\Newline)
                   (return (values (coerce buffer 'simple-string) nil)))
                  ((> (incf octets (%utf-8-octets c)) max-bytes)
                   (return :too-long))
                  (t (vector-push-extend c buffer))))))))

(defun %skip-line (stream)
  "Read and drop STREAM up to and including the next LF. → NIL at end of input."
  (loop for c = (read-char stream nil nil)
        do (cond ((null c) (return nil))
                 ((char= c #\Newline) (return t)))))

;;; Client: pending calls and the reader thread.

(defstruct (%cell (:constructor %make-cell ()))
  "One waiting RPC-CALL. STATUS is :WAITING until the reader stores the
response in MESSAGE (:DONE). Read and written under STATE-LOCK."
  (status :waiting)
  (message nil))

(defun %mark-closed (transport)
  "INPUT reached EOF, failed, or the transport was closed: every waiting call
and every later call signals \"peer closed\"."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (setf (transport-closed transport) t)
    (stack-concurrency:condition-broadcast (transport-state-cv transport))))

(defun %route-response (transport msg)
  (multiple-value-bind (id has-id) (gethash "id" msg)
    (when (and has-id
               (null (stack-concurrency:with-lock ((transport-state-lock transport))
                       (let ((cell (gethash id (transport-pending transport))))
                         (when cell
                           (remhash id (transport-pending transport))
                           (setf (%cell-message cell) msg
                                 (%cell-status cell) :done)
                           (stack-concurrency:condition-broadcast (transport-state-cv transport))
                           t)))))
      ;; Nobody waits for it (an unknown id, or the call timed out): dropped.
      (%log :debug "rpc response nobody waits for" :id id))))

(defun %no-request-handler (method params)
  (declare (ignore method params))
  (error 'rpc-protocol:rpc-method-not-found))

(defun stdio-rpc-after-answer (function)
  "0.10.0 (#50): in the handler of a request, have FUNCTION, of no arguments, called
in this thread once the answer was written, e.g. to send a notification that the
peer can only place with that answer. Several run in the order they were given; an
error in one is logged. After the whole line for a request in a batch. Anywhere else
(a notification's handler, a thread the handler made): at once. → T."
  (if *%after-answer*
      (push function (car *%after-answer*))
      (funcall function))
  t)

(defun %call-answering (function)
  "Call FUNCTION, which runs a request's handler and writes the answer, and then
what the handler gave STDIO-RPC-AFTER-ANSWER."
  (let ((after (list '())))
    (let ((*%after-answer* after))
      (funcall function))
    (dolist (function (reverse (car after)))
      (handler-case (funcall function)
        (serious-condition (c)
          (%log :error "rpc after-answer function failed" :condition (%condition-type c)))))))

(defun %handle-incoming (transport output kind msg)
  "Run the handler for the incoming notification, request or (0.6.0, a
server) batch MSG (KIND), in the calling thread, and write a request's or a
batch's answer. A serving transport's RPC-SERVE handler comes first."
  (let ((serve-handler (transport-serve-handler transport))
        (bindings (transport-serve-bindings transport)))
    (progv (car bindings) (cdr bindings)
      (ecase kind
        (:notification
         (let ((handler (or serve-handler (stdio-rpc-transport-on-notification transport))))
           (when handler
             ;; The header: an error in the handler is dropped, reading goes on.
             (handler-case (let ((*stdio-rpc-request-id* nil))
                             (%call-handler handler msg))
               (serious-condition (c) (%log-handler-failure c msg))))))
        (:request
         (%call-answering
          (lambda ()
            (let ((wire (%answer (or serve-handler
                                     (stdio-rpc-transport-on-request transport)
                                     #'%no-request-handler)
                                 msg)))
              (when wire
                (%write-answer transport output wire msg))))))
        (:batch
         ;; 0.6.0: a server's batch is answered as one line, as the :READER loop does.
         ;; 0.7.0: MSG is the classified (KIND VALUE) items.
         (%call-answering
          (lambda ()
            (let ((answers (remove nil (mapcar (lambda (item) (%serve-item serve-handler item)) msg))))
              (when answers
                (%write-answer transport output (format nil "[~{~a~^,~}]" answers)))))))))))

;;; 0.3.0: dispatch off the reader thread.

(defun %enqueue-locked (transport kind msg)
  "Queue MSG for the dispatcher thread; STATE-LOCK is held."
  (unless (transport-closed-by-user transport)
    (let ((cell (list (cons kind msg))))
      (if (transport-queue transport)
          (setf (cdr (transport-queue-tail transport)) cell)
          (setf (transport-queue transport) cell))
      (setf (transport-queue-tail transport) cell))
    (stack-concurrency:condition-broadcast (transport-state-cv transport))))

(defun %enqueue (transport kind msg)
  "Queue MSG for the dispatcher thread (under STATE-LOCK)."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (%enqueue-locked transport kind msg)))

(defun %take (transport)
  "Wait for the next queued (kind . message). → it, or NIL when the
dispatcher stops: the transport was closed by the user (the queue is
dropped), or the input reached EOF, the queue is empty and no barrier runs
or holds messages (0.6.1, #24: a barrier that answers after EOF still
releases what it held to this thread). A taken item counts as ACTIVE until
%DONE."
  (let ((lock (transport-state-lock transport))
        (cv (transport-state-cv transport)))
    (stack-concurrency:with-lock (lock)
      (loop
        (cond ((transport-closed-by-user transport)
               (setf (transport-queue transport) nil
                     (transport-queue-tail transport) nil
                     (transport-waiting transport) nil
                     (transport-waiting-barrier transport) nil)
               (return nil))
              ((transport-queue transport)
               (incf (transport-active transport))
               (return (pop (transport-queue transport))))
              ((and (transport-closed transport)
                    (not (transport-barrier-active transport))
                    (null (transport-held transport))
                    ;; 0.7.0: a waiting request may still send notifications here
                    (null (transport-waiting transport)))
               (return nil)))
        (stack-concurrency:condition-wait cv lock)))))

(defun %done (transport &optional thread output)
  "A handler off the reader thread finished (THREAD: a request worker, whose
slot goes to the next waiting request, 0.7.0)."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (decf (transport-active transport))
    (when thread
      (setf (transport-workers transport) (delete thread (transport-workers transport)))
      (%start-waiting-locked transport output))
    (stack-concurrency:condition-broadcast (transport-state-cv transport))))

(defun %dispatcher-loop (transport output)
  (catch '%stop-worker                  ; CLOSE-STDIO-RPC-TRANSPORT's last resort
    (loop for item = (%take transport)
          while item
          do (unwind-protect
                  (handler-case (%handle-incoming transport output (car item) (cdr item))
                    (serious-condition () nil))
               (%done transport)))))

(defun %spawn-request-locked (transport output kind msg &optional barrier)
  ":CONCURRENT, STATE-LOCK held: run the request (or 0.6.0 server batch) MSG
on a thread of its own. BARRIER (0.4.1): MSG is a barrier request; the
messages read from now on are held until its answer was written, then its
worker releases them."
  (unless (transport-closed-by-user transport)
    (incf (transport-active transport))
    (when barrier
      (setf (transport-barrier-active transport) t))
    (let (thread)
      ;; The worker removes itself under STATE-LOCK, held here until it is
      ;; pushed, so it is never removed before it is added.
      (setf thread
            (stack-concurrency:make-thread
             (lambda ()
               (unwind-protect
                    (catch '%stop-worker
                      (handler-case (%handle-incoming transport output kind msg)
                        (serious-condition () nil)))
                 ;; The answer is written (or could not be): what came after
                 ;; the barrier goes now, before this worker counts as done.
                 (when barrier
                   (%release-held transport output))
                 (%done transport (stack-concurrency:current-thread) output)))
             :name "stdio-rpc request"))
      (push thread (transport-workers transport)))))

;;; 0.4.1: barriers (:CONCURRENT, see the header).

(defun %barrier-request-p (transport kind msg)
  (and (eq kind :request)
       (stdio-rpc-transport-barrier-methods transport)
       (member (gethash "method" msg) (stdio-rpc-transport-barrier-methods transport)
               :test #'equal)
       t))

(defun %dispatch-concurrent-locked (transport output kind msg)
  ":CONCURRENT, STATE-LOCK held: the request (or server batch) MSG to a thread
of its own, the notification MSG to the dispatcher, or MSG held behind the
barrier that runs. 0.7.0 (#31): a request over :MAX-CONCURRENT, or read while
others wait, waits in WAITING; so does everything read while a barrier waits."
  (cond ((transport-closed-by-user transport) nil)
        ((transport-barrier-active transport)
         (setf (transport-held transport)
               (nconc (transport-held transport) (list (cons kind msg)))))
        ((or (transport-waiting-barrier transport)
             (and (member kind '(:request :batch))
                  (or (transport-waiting transport)
                      (>= (length (transport-workers transport))
                          (stdio-rpc-transport-max-concurrent transport)))))
         (when (%barrier-request-p transport kind msg)
           (setf (transport-waiting-barrier transport) t))
         (setf (transport-waiting transport)
               (nconc (transport-waiting transport) (list (cons kind msg)))))
        ((member kind '(:request :batch))
         (%spawn-request-locked transport output kind msg
                                (%barrier-request-p transport kind msg)))
        (t (%enqueue-locked transport kind msg))))

(defun %start-waiting-locked (transport output)
  "0.7.0 (#31), STATE-LOCK held: start what waits in WAITING, oldest first,
while a request slot is free and no barrier runs."
  (if (transport-closed-by-user transport)
      (setf (transport-waiting transport) nil
            (transport-waiting-barrier transport) nil)
      (loop while (and (transport-waiting transport)
                       (not (transport-barrier-active transport))
                       (or (not (member (car (first (transport-waiting transport)))
                                        '(:request :batch)))
                           (< (length (transport-workers transport))
                              (stdio-rpc-transport-max-concurrent transport))))
            do (destructuring-bind (kind . msg) (pop (transport-waiting transport))
                 (let ((barrier (%barrier-request-p transport kind msg)))
                   (when barrier
                     (setf (transport-waiting-barrier transport)
                           (and (find-if (lambda (item)
                                           (%barrier-request-p transport (car item) (cdr item)))
                                         (transport-waiting transport))
                                t)))
                   (if (member kind '(:request :batch))
                       (%spawn-request-locked transport output kind msg barrier)
                       (%enqueue-locked transport kind msg)))))))

(defun %release-held (transport output)
  "A barrier's answer is out: start what waits for a slot (read before what was
held, 0.7.0), then dispatch the messages held behind the barrier, oldest
first, until one of them is a barrier again (it holds the rest)."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (setf (transport-barrier-active transport) nil)
    (if (transport-closed-by-user transport)
        (setf (transport-held transport) nil)
        (progn
          (%start-waiting-locked transport output)
          (loop while (and (transport-held transport)
                           (not (transport-barrier-active transport)))
                do (destructuring-bind (kind . msg) (pop (transport-held transport))
                     (%dispatch-concurrent-locked transport output kind msg)))))
    (stack-concurrency:condition-broadcast (transport-state-cv transport))))

(defun %serves-p (transport)
  "True when TRANSPORT answers bad lines: it has ON-REQUEST, or RPC-SERVE runs
it dispatched (0.6.0)."
  (or (stdio-rpc-transport-on-request transport)
      (transport-serve-handler transport)))

(defun %dispatch-off-reader (transport output kind msg)
  "Hand MSG (KIND) to the thread :DISPATCH names, or run it here (:READER)."
  (ecase (stdio-rpc-transport-dispatch transport)
    (:reader (%handle-incoming transport output kind msg))
    (:serial (%enqueue transport kind msg))
    (:concurrent (stack-concurrency:with-lock ((transport-state-lock transport))
                   (%dispatch-concurrent-locked transport output kind msg)))))

(defun %route-item (transport output item)
  "Route one classified (KIND VALUE) batch item read by the client's reader.
→ its -32600 wire answer when it was refused and the transport serves (has
ON-REQUEST, or a dispatched RPC-SERVE runs it), else NIL (0.3.1)."
  (destructuring-bind (kind value) item
    (ecase kind
      (:response (%route-response transport value) nil)
      (:error
       (%log-refused rpc-protocol:+invalid-request+)
       (and (%serves-p transport) value))
      ((:notification :request)
       (%dispatch-off-reader transport output kind value)
       nil))))

(defun %route-line (transport output line &optional truncated)
  "Route one line read by the client's reader (see the header). TRUNCATED:
the line was cut short by EOF. A response is decoded once and routed; any
other line goes through RPC-PROTOCOL-JSON:CLASSIFY-REQUEST (0.7.0)."
  (when (%blank-line-p line)
    (return-from %route-line nil))
  (let ((decoded (handler-case (rpc-protocol:decode-message line)
                   (error () '%not-json))))
    (when (%response-p decoded)
      (%route-response transport decoded)
      (return-from %route-line nil))
    (let* ((serves (%serves-p transport))
           (wire
             (multiple-value-bind (kind value code) (rpc-protocol-json:classify-request line)
               (ecase kind
                 ;; 0.3.1: a peer that serves answers; never -32700 for a cut line.
                 (:error
                  (%log-refused code)
                  (and serves
                       (not (and truncated (eql code rpc-protocol:+parse-error+)))
                       value))
                 ((:request :notification)
                  (%dispatch-off-reader transport output kind value)
                  nil)
                 (:batch
                  (let ((items (%mark-responses value decoded)))
                    (if (transport-serve-handler transport)
                        ;; 0.6.0: a dispatched server answers a batch as one line.
                        ;; 0.9.0 (#43): its responses go to the waiting calls here;
                        ;; a handler run would drop them.
                        (let ((rest (loop for item in items
                                          if (eq :response (first item))
                                            do (%route-response transport (second item))
                                          else collect item)))
                          (when rest
                            (%dispatch-off-reader transport output :batch rest))
                          nil)
                        (let ((answers (remove nil (mapcar (lambda (item)
                                                             (%route-item transport output item))
                                                           items))))
                          (and answers (format nil "[~{~a~^,~}]" answers))))))))))
      (when wire
        (%write-answer transport output wire)))))

(defun %write-answer (transport output wire &optional msg)
  "Write WIRE, the answer to MSG (when known), under the write lock. A peer
that went away cannot be answered; the answer is dropped."
  (handler-case (%write-json-line output wire transport)
    (error (c)
      (apply #'%log (if (transport-closed-by-user transport) :debug :warn)
             "rpc answer not written"
             :condition (%condition-text c) (and msg (%message-fields msg)))
      nil)))

(defun %reader-loop (transport input output)
  (catch '%stop-reader                  ; CLOSE-STDIO-RPC-TRANSPORT's last resort
    (unwind-protect
         ;; A read failure (a stream closed under the reader, a decoding
         ;; error) is the peer closing: nothing escapes the thread function,
         ;; so the reader never reaches the debugger.
         (handler-case
             (let ((max-bytes (stdio-rpc-transport-max-line-bytes transport)))
               (loop
                 (multiple-value-bind (line truncated) (%read-line-bounded input max-bytes)
                   (case line
                     (:eof (return))
                     (:too-long
                      (%log-refused rpc-protocol:+parse-error+)
                      ;; 0.7.0 (#31): answered now, the rest skipped.
                      (when (%serves-p transport)
                        (%write-answer transport output (%line-too-long max-bytes)))
                      (unless (%skip-line input) (return)))
                     (t (handler-case (%route-line transport output line truncated)
                          (serious-condition (c)
                            (%log :warn "rpc line not handled" :condition (%condition-type c)))))))))
           (serious-condition (c)
             ;; A close by the user ends the read this way too.
             (%log (if (transport-closed-by-user transport) :debug :warn)
                   "rpc read failed" :condition (%condition-text c))))
      (%mark-closed transport))))

(defun %ensure-reader (transport input output)
  "Start the reader thread on INPUT unless it runs or the transport is closed.
The handlers then see this thread's io syntax (0.6.2, #26)."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (unless (or (transport-reader transport) (transport-serving transport)
                (transport-closed transport))
      (setf (transport-serve-bindings transport)
            (%capture-bindings *inherited-io-syntax*))
      (unless (eq :reader (stdio-rpc-transport-dispatch transport))
        (setf (transport-dispatcher transport)
              (stack-concurrency:make-thread (lambda () (%dispatcher-loop transport output))
                               :name "stdio-rpc dispatcher")))
      (setf (transport-reader transport)
            (stack-concurrency:make-thread (lambda () (%reader-loop transport input output))
                             :name "stdio-rpc reader"))))
  transport)

(defun stdio-rpc-transport-wait-closed (transport &key timeout)
  "See the header (0.3.0). → T once the input is closed and no handler runs,
NIL when TIMEOUT seconds passed first."
  (multiple-value-call #'%ensure-reader transport (%ensure-io transport))
  (let ((lock (transport-state-lock transport))
        (cv (transport-state-cv transport))
        (deadline (and timeout
                       (+ (get-internal-real-time)
                          (round (* timeout internal-time-units-per-second))))))
    (stack-concurrency:with-lock (lock)
      (loop
        (when (and (or (transport-closed transport) (transport-closed-by-user transport))
                   (zerop (transport-active transport))
                   (or (transport-closed-by-user transport)
                       (and (null (transport-queue transport))
                            ;; 0.4.1: held behind a barrier
                            (and (null (transport-held transport))
                                 ;; 0.7.0: waiting for a request slot
                                 (null (transport-waiting transport))))))
          (return t))
        (if deadline
            (let ((remaining (/ (- deadline (get-internal-real-time))
                                internal-time-units-per-second)))
              (when (<= remaining 0) (return nil))
              (stack-concurrency:condition-wait cv lock :timeout remaining))
            (stack-concurrency:condition-wait cv lock))))))

(defun stdio-rpc-transport-peer-closed-p (transport)
  "0.10.0 (#50): is the input closed (EOF, a failed read, or TRANSPORT was closed)?
True also while handlers run, unlike STDIO-RPC-TRANSPORT-WAIT-CLOSED: a handler that
takes long asks this to learn that nobody waits for its answer. Does not wait, and
starts no reader."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (and (or (transport-closed transport) (transport-closed-by-user transport)) t)))

(defun %await (transport cell timeout)
  "Wait, under STATE-LOCK, until CELL is answered, the transport closes, or
TIMEOUT seconds pass. → :DONE, :CLOSED or :TIMEOUT."
  (let ((lock (transport-state-lock transport))
        (cv (transport-state-cv transport))
        (deadline (and timeout
                       (+ (get-internal-real-time)
                          (round (* timeout internal-time-units-per-second))))))
    (stack-concurrency:with-lock (lock)
      (loop
        (cond ((eq :done (%cell-status cell)) (return :done))
              ((transport-closed transport) (return :closed)))
        (if deadline
            (let ((remaining (/ (- deadline (get-internal-real-time))
                                internal-time-units-per-second)))
              (when (<= remaining 0) (return :timeout))
              (stack-concurrency:condition-wait cv lock :timeout remaining))
            (stack-concurrency:condition-wait cv lock))))))

(defun %refuse-call (method)
  "Signal for an RPC-CALL whose response nobody could read."
  (error 'rpc-protocol:rpc-error
         :message (format nil "rpc-call ~s ~a" method
                          "while the only reader runs the handlers would deadlock; use :dispatch :serial or :concurrent")
         :code rpc-protocol:+internal-error+))

(defun %send-line (transport output wire)
  "Write WIRE under the write lock. A peer that went away signals
STDIO-RPC-PEER-CLOSED (0.9.0, #42: for notifications too)."
  (handler-case (%write-json-line output wire transport)
    (stream-error (e) (%peer-closed (princ-to-string e)))))

(defmethod rpc-protocol:backend-rpc-call
    ((transport stdio-rpc-transport) method params &key timeout id)
  (when (eq (stack-concurrency:current-thread) (transport-reader transport))
    (%refuse-call method))
  (multiple-value-bind (in out) (%ensure-io transport)
    (let ((cell (%make-cell))
          (pending (transport-pending transport)))
      ;; Register before writing: a fast peer must find the cell.
      (stack-concurrency:with-lock ((transport-state-lock transport))
        (when (transport-serving transport)
          (%refuse-call method))
        (when (transport-closed transport)
          (%peer-closed))
        (setf id (or id (incf (transport-next-id transport)))
              (gethash id pending) cell))
      (unwind-protect
           (progn
             (%ensure-reader transport in out)
             (%send-line transport out (rpc-protocol:encode-request method params :id id))
             (ecase (%await transport cell timeout)
               (:done (rpc-protocol-json:response-result (%cell-message cell)))
               (:closed (%peer-closed))
               (:timeout
                (error 'stdio-rpc-timeout
                       :method method :seconds timeout
                       :message (format nil "~s timed out after ~a s" method timeout)))))
        ;; Timeout, peer closed or unwind: a late response finds no cell.
        (stack-concurrency:with-lock ((transport-state-lock transport))
          (when (eq cell (gethash id pending))
            (remhash id pending)))))))

(defmethod rpc-protocol:backend-rpc-notify
    ((transport stdio-rpc-transport) method params)
  (multiple-value-bind (in out) (%ensure-io transport)
    (declare (ignore in))
    (%send-line transport out (rpc-protocol:encode-notification method params))
    t))

;;; 0.6.0: the server loop dispatches (#22). RPC-SERVE takes :DISPATCH,
;;; default the transport's (MAKE-STDIO-RPC-TRANSPORT :DISPATCH, :READER
;;; unless given). :READER is the loop above: one line at a time on the
;;; calling thread. :SERIAL and :CONCURRENT: the calling thread reads and
;;; routes as a client's reader does, and the handlers run off it with the
;;; client-mode guarantees: notifications one at a time in arrival order on
;;; one dispatcher thread; :CONCURRENT runs each request on a thread of its
;;; own, so a slow request does not hold the others, and a notification
;;; (a cancel) is handled while a request runs; :BARRIER-METHODS hold what
;;; was read after a barrier ("initialize") until its answer is out. Answers
;;; go out whole under the write lock, in any order. A batch is handled as
;;; one unit and answered as one array line. A handler may RPC-CALL the peer
;;; (the serving thread routes the response). The handlers see the serving
;;; thread's standard streams and (0.6.2) its io syntax. RPC-SERVE returns
;;; at EOF once every handler finished.
;;; In every mode and on both sides, a handler's SERIOUS-CONDITION that is
;;; not an ERROR (STORAGE-CONDITION: stack or heap exhausted) is answered
;;; like an ERROR, -32603 with its text (a notification's is dropped), and
;;; the loop goes on.
(defparameter *serve-bound-streams*
  '(*standard-output* *error-output* *trace-output* *standard-input* *debug-io* *query-io*)
  "Specials whose serving-thread values the handler threads of a dispatched
RPC-SERVE see (0.6.0), as the :READER loop's handlers do.")

(defun %refuse-client ()
  (error 'rpc-protocol:rpc-error
         :message "the transport is a client or already served (something reads its input)"
         :code rpc-protocol:+internal-error+))

(defun %serve-dispatched (transport handler input output)
  "RPC-SERVE under :SERIAL or :CONCURRENT (0.6.0, #22): this thread reads and
routes as a client's reader does; handlers run where :DISPATCH says. Returns
once the input reached EOF and every handler finished."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (when (or (transport-reader transport) (transport-serving transport))
      (%refuse-client))
    (setf (transport-serve-handler transport) handler
          (transport-serve-bindings transport)
          (%capture-bindings (append *serve-bound-streams* *inherited-io-syntax*))
          ;; A handler's RPC-CALL then finds the reader (this thread) and
          ;; waits for its response; no second reader is started.
          (transport-reader transport) (stack-concurrency:current-thread)
          (transport-dispatcher transport)
          (stack-concurrency:make-thread (lambda () (%dispatcher-loop transport output))
                           :name "stdio-rpc dispatcher")))
  (unwind-protect (%reader-loop transport input output)
    ;; 0.9.0 (#41): this thread is the caller's again; close must not wait
    ;; for it or interrupt it.
    (stack-concurrency:with-lock ((transport-state-lock transport))
      (setf (transport-reader transport) nil)))
  (stdio-rpc-transport-wait-closed transport)
  (let ((dispatcher (transport-dispatcher transport)))
    (when dispatcher
      (%join-reader dispatcher 5)))
  (setf (transport-serve-handler transport) nil)
  transport)

(defun %serve-in-order (transport handler input output)
  "RPC-SERVE under :READER: this thread reads a line, runs HANDLER and writes
the answer. 0.9.0 (#40): SERVING is true meanwhile, so nothing starts a second
reader on INPUT; at EOF the transport is closed, as a dispatched serve's is."
  (stack-concurrency:with-lock ((transport-state-lock transport))
    (when (or (transport-reader transport) (transport-serving transport))
      (%refuse-client))
    (setf (transport-serving transport) t))
  (unwind-protect
       (let ((max-bytes (stdio-rpc-transport-max-line-bytes transport)))
         (loop
           (multiple-value-bind (line truncated) (%read-line-bounded input max-bytes)
             (case line
               (:eof (return))
               (:too-long
                (%log-refused rpc-protocol:+parse-error+)
                ;; 0.7.0 (#31)
                (%write-answer transport output (%line-too-long max-bytes))
                (unless (%skip-line input) (return)))
               (t
                (%call-answering
                 (lambda ()
                   (let ((wire (%serve-line handler line truncated)))
                     (when wire
                       (%write-answer transport output wire)))))))))
         (%mark-closed transport))
    (stack-concurrency:with-lock ((transport-state-lock transport))
      (setf (transport-serving transport) nil)))
  transport)

(defmethod rpc-protocol:backend-rpc-serve
    ((transport stdio-rpc-transport) handler
     &key (dispatch (stdio-rpc-transport-dispatch transport)))
  "See the header. DISPATCH (0.6.0, #22): :READER (the default for a
transport made without :DISPATCH) answers one line at a time on this thread;
:SERIAL and :CONCURRENT run the handlers off it (see the header)."
  (check-type dispatch (member :reader :serial :concurrent))
  (when (transport-reader transport)
    (%refuse-client))
  (multiple-value-bind (in out) (%ensure-io transport)
    (cond ((eq dispatch :reader)
           (%serve-in-order transport handler in out))
          (t
           (setf (slot-value transport 'dispatch) dispatch)
           (%serve-dispatched transport handler in out)))))

;;; Close.

(defgeneric %close-wakes-reader-p (stream)
  (:documentation "True when closing STREAM from another thread is safe and
ends a read blocked on it (the in-memory pipes of src/pipe.lisp).")
  (:method ((stream t)) nil))

(defun %close-quietly (stream)
  ;; Close's own cleanup: a stream that fails to close is already gone.
  (when stream
    (handler-case (close stream) (error () nil))))

(defun %close-output (transport)
  "Close OUTPUT (the peer sees EOF). The write lock is taken when it can be,
so a line is not cut in half; a writer blocked on a full pipe holds it, and
closing the pipe is what wakes that writer, so the close does not wait for
it more than a second."
  (let ((out (transport-output transport))
        (lock (transport-write-lock transport)))
    (when out
      (if (stack-concurrency:acquire-lock lock :timeout 1)
          (unwind-protect (%close-quietly out)
            (stack-concurrency:release-lock lock))
          (%close-quietly out)))))

(defun %stop-process (process force timeout)
  (unless force
    (handler-case (process-protocol:wait process :timeout timeout)
      (process-protocol:process-timeout-error () nil)))
  (when (process-protocol:alive-p process)
    (handler-case (process-protocol:kill process :force t)
      (error () nil))
    (handler-case (process-protocol:wait process :timeout 5)
      (process-protocol:process-timeout-error () nil))))

(defun %join-reader (thread seconds &optional (left-p (constantly nil)))
  "Join THREAD when it ends within SECONDS. → T, or NIL while it still runs.
LEFT-P (0.9.0, #41) true: THREAD no longer works for the transport; → T
without a join."
  (let ((deadline (+ (get-internal-real-time)
                     (round (* seconds internal-time-units-per-second)))))
    (loop
      (cond ((funcall left-p)
             (return t))
            ((not (stack-concurrency:thread-alive-p thread))
             (handler-case (stack-concurrency:join-thread thread) (error () nil))
             (return t))
            ((>= (get-internal-real-time) deadline)
             (return nil)))
      (sleep 0.01))))

(defun %close-bounded (stream seconds)
  "Close STREAM on a helper thread and wait for it up to SECONDS. → T when it
was closed in time. On Windows, closing a pipe while another thread's read is
pending blocks until that read ends (rpc-backend-stdio#10, #12)."
  (or (null stream)
      (%join-reader (stack-concurrency:make-thread (lambda () (%close-quietly stream))
                                     :name "stdio-rpc close")
                    seconds)))

(defun close-stdio-rpc-transport (transport &key force (timeout 5) (grace 3))
  "See the header (0.2.0: stdin first, TIMEOUT, the reader thread; 0.3.1:
GRACE seconds for EOF on the child's stdout once it exited)."
  (check-type grace (real 0))
  (when (stack-concurrency:with-lock ((transport-state-lock transport))
          (prog1 (shiftf (transport-closed-by-user transport) t)
            ;; The dispatcher stops taking queued messages.
            (stack-concurrency:condition-broadcast (transport-state-cv transport))))
    (return-from close-stdio-rpc-transport transport))
  (let ((process (transport-process transport))
        (input (transport-input transport))
        (reader (transport-reader transport)))
    ;; 1. Our output: the child's stdin, or the pipe the peer reads.
    (%close-output transport)
    ;; 2. The child: exits at EOF, or is killed.
    (when process
      (%stop-process process force timeout)
      (%log-child transport "rpc child ended"
                  :exit-code (ignore-errors (process-protocol:process-exit-code process))))
    ;; 3. The reader. An in-memory pipe wakes its reader on close; a child's
    ;;    stdout reaches EOF when it exits. Other streams are closed after a
    ;;    short wait, which ends a blocked read with an error (caught there).
    ;;    0.3.1: every wait is bounded; another process may hold the child's
    ;;    stdout, so EOF may never come (#12).
    (let ((input-closed nil))
      (when (%close-wakes-reader-p input)
        (%close-quietly input)
        (setf input-closed t))
      ;; 0.9.0 (#41): a handler on the reader thread may close its own
      ;; transport; the reader then ends after it.
      (when (and reader (not (eq reader (stack-concurrency:current-thread))))
        (flet ((left-p () (not (eq reader (transport-reader transport)))))
          (unless (%join-reader reader (if process grace 0.5) #'left-p)
            (when process
              (warn 'stdio-rpc-pipe-held :process process :seconds grace))
            ;; Tried once: a close still blocked on its helper thread is not
            ;; tried again below.
            (%close-bounded input 1)
            (setf input-closed t)
            (unless (%join-reader reader 1 #'left-p)
              ;; Last resort: a read that close cannot wake (a foreign stream).
              ;; The reader unwinds to its CATCH, marking the transport closed.
              ;; A serving thread that left meanwhile has no such CATCH.
              (handler-case
                  (stack-concurrency:interrupt-thread
                   reader (lambda ()
                            (unless (left-p)
                              (handler-case (throw '%stop-reader nil)
                                (control-error () nil)))))
                (error () nil))
              (%join-reader reader 1 #'left-p)))))
      (unless input-closed
        (%close-bounded input 1)))
    ;; 4. Waiting calls get "peer closed".
    (%mark-closed transport)
    ;; 5. (0.3.0) The dispatcher and the request workers: their calls now
    ;;    fail and their answers cannot be written, so they end; one blocked
    ;;    on something else is unwound after a grace period.
    (%stop-workers transport))
  transport)

(defun %stop-workers (transport)
  (flet ((threads ()
           (stack-concurrency:with-lock ((transport-state-lock transport))
             (let ((d (transport-dispatcher transport)))
               ;; 0.9.0 (#41): not the thread of a handler that closes its own transport
               (remove (stack-concurrency:current-thread)
                       (append (and d (list d)) (copy-list (transport-workers transport))))))))
    (let ((deadline (+ (get-internal-real-time) (* 2 internal-time-units-per-second))))
      (loop while (and (some #'stack-concurrency:thread-alive-p (threads))
                       (< (get-internal-real-time) deadline))
            do (sleep 0.01)))
    (dolist (thread (threads))
      (when (stack-concurrency:thread-alive-p thread)
        (handler-case (stack-concurrency:interrupt-thread thread (lambda () (throw '%stop-worker nil)))
          (error () nil))))
    (dolist (thread (threads))
      (%join-reader thread 1))))

(use-stdio-rpc-transport)
