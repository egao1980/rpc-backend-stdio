# rpc-backend-stdio

stdio (newline JSON-RPC) transport for rpc-protocol.

Part of [cl-stack](https://github.com/egao1980/cl-stack) agent-wire ([brief](https://github.com/egao1980/cl-stack/blob/main/docs/capabilities/agent-wire.md)).

```lisp
(asdf:load-system "rpc-backend-stdio")

(let ((tx (rpc-backend-stdio:make-stdio-rpc-transport
           :command '("sbcl" "--script" "scripts/echo-server.lisp"))))
  (rpc-protocol:rpc-call "echo" "hi" :transport tx))
```

`sbcl --load scripts/live-stdio.lisp` (process-protocol × UIOP).

### Peer mode: handlers that call back (0.3.0)

A client-mode transport (one with `:on-request` / `:on-notification`) runs its
handlers where `:dispatch` says:

| `:dispatch` | requests | notifications |
|---|---|---|
| `:reader` (default, 0.2.0) | on the reader thread; an `rpc-call` on that transport signals at once, since it could never be answered (0.9.0: under `rpc-serve`, from any thread) | reader thread, in order |
| `:serial` | one dispatcher thread, one at a time, arrival order | same thread, interleaved in arrival order |
| `:concurrent` | a thread per request, at once | one dispatcher thread, in order |

Off the reader, a handler may `rpc-call` its peer and wait (ACP:
`session/prompt` → `session/request_permission`); responses are always routed
by the reader. Notifications are always handled one at a time, in arrival
order. `*stdio-rpc-request-id*` is the running request's id.
`close-stdio-rpc-transport` drops queued messages, fails the handlers' pending
calls with "peer closed" and joins the workers;
`stdio-rpc-transport-wait-closed` blocks until the peer's EOF and the handlers
are done.

```lisp
(make-stdio-rpc-transport :on-request #'handle :on-notification #'note
                          :dispatch :concurrent)
```

### 0.3.1

- A transport with `:on-request` answers lines it cannot use as the server
  loop does: not JSON → -32700 `Parse error` (`"id": null`), not a valid
  envelope → -32600 `Invalid Request`, and reads on. Without `:on-request`
  they are dropped. A last line cut short by EOF is never answered.
- `close-stdio-rpc-transport … :grace 3`: once the child exited, EOF on its
  stdout is waited for `grace` seconds at most. If another process still holds
  the pipe, `stdio-rpc-pipe-held` (a `warning`) is signalled, the stream is
  closed and close returns.

### 0.3.2

- `-32700` / `-32600` answers carry `"id":null` on the wire (0.3.1 wrote
  `"id":false`).
- `stdio-rpc-peer-closed`: the "peer closed" condition, a subclass of
  `rpc-protocol:rpc-error` with code -32603 (existing handlers still match).
- `:class` on `make-stdio-rpc-transport` / `make-stdio-rpc-pair`: instantiate a
  subclass of `stdio-rpc-transport`.

CI: canned [`cl-repository`](https://github.com/egao1980/cl-repository) (`test-system.yml` / `setup-client` + `ci`). Deps from `ghcr.io/egao1980/cl-systems`.

## License

MIT

### The child's environment and directory (0.4.0)

`:command` children take `:env` (entries `(name . value)` or `"NAME=VALUE"`),
`:env-mode` (`:merge`, the default: over the inherited environment, a NIL value
unsets; `:replace`: exactly `:env`) and `:directory`, passed to
`process-protocol:launch`.

```lisp
(make-stdio-rpc-transport :command '("my-server") :env '(("TOKEN" . "x"))
                          :directory #p"/srv/project/" :error-output log-path)
```

### Barrier requests (0.4.1)

Under `:dispatch :concurrent` every request runs on a thread of its own, so a
request a peer pipelines after `initialize` (without waiting for its answer)
could run before `initialize` was handled. `:barrier-methods` names the
requests that must finish first: the requests and notifications read after
one of them are held until its answer has been written, then dispatched in
arrival order. Responses are routed as they arrive, so the barrier's handler
may still call the peer. `:serial` and `:reader` are in order already.

```lisp
(make-stdio-rpc-transport :input in :output out :dispatch :concurrent
                          :on-request #'handle :barrier-methods '("initialize"))
```

### Starting a client on purpose (0.5.0)

`(start-stdio-rpc-transport tx)` launches a `:command` child now (a bad
command fails here, and `stdio-rpc-transport-process` has its pid before the
first request) and starts the reader thread. `:start-reader nil` on
`make-stdio-rpc-transport` / `make-stdio-rpc-pair` keeps the constructor from
starting the reader, so a subclass can finish its setup before the first
incoming message is handled.

```lisp
(let ((tx (make-stdio-rpc-transport :command '("my-agent") :on-request #'handle
                                    :start-reader nil)))
  (setf *agent* tx)
  (start-stdio-rpc-transport tx))
```

Close a client with `close-stdio-rpc-transport` (or let the peer close
first). Closing its input stream yourself while the reader is blocked on it
hangs on Windows (#10).

### A server that handles requests at once (0.6.0)

`rpc-serve` takes `:dispatch` (default: the transport's, `:reader` unless
given). `:reader` answers one line at a time, as before. With `:concurrent`
each request runs on a thread of its own, so a slow one does not hold the
rest; notifications run one at a time, in order, on one dispatcher thread (a
cancel is seen while the request runs). `:barrier-methods` holds what was
read after `initialize` until its answer is out. A batch is answered as one
line. A handler may `rpc-call` the client. `rpc-serve` returns at EOF once
every handler finished.

```lisp
(rpc-protocol:rpc-serve #'handle
  :transport (make-stdio-rpc-transport :dispatch :concurrent
                                       :barrier-methods '("initialize")))
;; or (rpc-protocol:backend-rpc-serve tx #'handle :dispatch :concurrent)
```

In every mode, a handler that exhausts the stack or heap (a
`storage-condition`) is answered with -32603, like an `error`; the process
goes on.

### 0.6.1

- Input that ends while a barrier request still runs: what it held (a
  notification, a request) is still dispatched, and `rpc-serve` /
  `stdio-rpc-transport-wait-closed` return after it (#24). Before, the held
  notification was lost and `rpc-serve` never returned.

### 0.6.2

- Handlers on the transport's own threads (`:serial` / `:concurrent`
  workers and dispatcher, a client's reader) see the printer and reader
  settings of the thread that started them (`rpc-serve`'s caller, or the
  thread that started a client): `*print-readably*`, `*package*`,
  `*read-default-float-format*`, … (#26). Before, they ran under the
  standard io syntax a new thread gets, so `~S` of a base-string printed
  `#A((3) BASE-CHAR . "abc")` and an unreadable object signalled. A
  handler's own bindings still win.

### 0.6.3

- Threads, locks and condition variables come from concurrency-protocol
  0.1.0; bordeaux-threads is gone (#28). On CCL a close no longer fails
  with "ACQUIRE-LOCK does not implement :TIMEOUT".
- New threads see global values, not bt2's standard io syntax; handler
  threads still get the starting thread's io syntax (0.6.2).
- `make-stdio-pipe` ends answer `open-stream-p` after a close on CCL too.
- Tests pass on SBCL, CCL and ECL. ECL skips the stack-exhaustion cases:
  a stack overflow in a thread kills the ECL image (#29).

### 0.7.0

- `:max-concurrent` (default 32): under `:concurrent` at most this many
  requests run at once; the rest wait in arrival order (#31).
- `:max-line-bytes` (default 32 MiB, `nil` = no limit): a longer line is
  answered -32700 as soon as it passes the limit, without reading it whole;
  its rest is skipped (#31).
- `:command`: overlapping first calls launch the child once (#32).
- Requests and replies go through rpc-protocol-json 0.2.0
  (`classify-request`, `response-result`, `encode-condition-response`) (#33).
  Changes: error messages are rpc-protocol-json's (`parse error`,
  `invalid request: …`); an `id` must be a string, an integer or null; a
  handler condition other than `rpc-error` answers -32603 `internal error`,
  its text only with `rpc-protocol-json:*expose-internal-errors*`.

### 0.8.0

Catch `rpc-protocol:rpc-timeout` for a missed deadline and
`rpc-protocol:rpc-transport-error` for other connection failures.
The stdio conditions `stdio-rpc-timeout` and `stdio-rpc-peer-closed`
inherit from these types and keep their existing reports and readers.
Errors returned by the peer still reach `rpc-protocol:rpc-error`.

### 0.9.0

- ABCL: a handler that exhausts the stack is answered -32603 and the server
  goes on. Before, the thread could be lost (concurrency-protocol 0.4.0
  `call-with-stack-guard`) (#36).
- A `:reader` server owns its input: `rpc-call` on its transport, from any
  thread, signals an `rpc-error` at once (use `:serial` or `:concurrent`), and
  `stdio-rpc-transport-wait-closed` waits without reading. Before, both started
  a second reader and later requests were lost (#40).
- `close-stdio-rpc-transport` after `rpc-serve` returned no longer waits for
  the thread that served, nor interrupts it. A handler may close its own
  transport (#41).
- `rpc-notify` to a peer that is gone signals `stdio-rpc-peer-closed` (an
  `rpc-transport-error`), as `rpc-call` does; it was a raw `stream-error`. A
  `:reader` server drops answers it cannot write and returns at EOF (#42).
- `:serial` / `:concurrent` servers: a response inside a batch reaches the
  `rpc-call` that waits for it (#43).
- Log lines through log-protocol (`stack-log`), which writes to standard error
  by default (#44). Their logger is `RPC-BACKEND-STDIO` (0.9.1, #46). They never hold params or the text of a line.
  Of a handler's error they give the type; its text can hold the params (0.9.2, #48).
  To see the text, log it in the handler. A stream's error is logged with its text.

| level | line |
|---|---|
| error | `rpc handler failed` (method, id, condition) |
| warn | `rpc line refused` (code), `rpc line not handled`, `rpc read failed`, `rpc answer not written` |
| debug | an `rpc-error` a handler signals, `rpc response nobody waits for`, `rpc child started` / `ended` (program, pid) |

### 0.10.0

- `(stdio-rpc-after-answer function)` in a request's handler: FUNCTION runs in
  that thread once the answer was written, e.g. to send a notification that the
  peer can only place with the answer. Elsewhere it runs at once (#50).
- `(stdio-rpc-transport-peer-closed-p transport)`: is the input closed? True also
  while handlers run, so a long one can stop when nobody waits for it (#50).
