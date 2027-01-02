(defsystem "rpc-backend-stdio"
  :version "0.10.0"
  :description "stdio (newline JSON-RPC) transport for rpc-protocol: a server loop that answers parse and request errors and dispatches handlers (:dispatch :serial / :concurrent, 0.6.0), a client that demultiplexes responses, notifications and server requests on a reader thread, request handlers dispatched off the reader (:dispatch :serial / :concurrent) so they can call the peer back, serious conditions (stack / heap exhaustion) answered -32603, peer-mode parse / envelope error answers, a bounded close, the :command child's environment and working directory, barrier requests (:barrier-methods: what a peer pipelines after an initialize waits for its answer), and in-memory pipe pairs for tests"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "rpc-protocol" "0.4.0")
               ;; 0.7.0 (#33): classify-request, response-result, encode-condition-response.
               (:version "rpc-protocol-json" "0.2.0")
               "process-protocol"
               (:version "concurrency-protocol" "0.4.0") (:version "log-protocol" "0.3.0") "trivial-gray-streams")
  :properties (:cl-repo (:ci (:with ("dissect"))))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "backend")
               (:file "pipe"))
  :in-order-to ((test-op (test-op "rpc-backend-stdio/tests"))))

(defsystem "rpc-backend-stdio/tests"
  :depends-on ("rpc-backend-stdio" "process-backend-uiop" "concurrency-protocol" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2"))
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "fixtures")
               (:file "backend-test")
               ;; 0.2.0
               (:file "peer-test")
               ;; 0.3.0
               (:file "dispatch-test")
               ;; 0.3.1
               (:file "errors-close-test")
               ;; 0.3.2
               (:file "extension-test")
               ;; 0.4.0
               (:file "command-env-test")
               ;; 0.4.1
               (:file "barrier-test")
               ;; 0.5.0
               (:file "start-test")
               (:file "serve-dispatch-test")
               ;; 0.6.2
               (:file "io-syntax-test")
               ;; 0.7.0
               (:file "limits-test")
               (:file "lifecycle-test")
               (:file "after-answer-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
