(in-package #:rpc-backend-stdio/tests)

;;; 0.5.0 (#9, #16): START-STDIO-RPC-TRANSPORT and :START-READER.
;;; Helpers are in peer-test.lisp.

(deftest start-reader-nil-defers-the-reader
  (multiple-value-bind (in out) (rpc-backend-stdio:make-stdio-pipe)
    (let* ((seen '())
           (lock (stack-concurrency:make-lock))
           (tx (rpc-backend-stdio:make-stdio-rpc-transport
                :input in :output (make-broadcast-stream)
                :start-reader nil
                :on-notification (lambda (m p)
                                   (stack-concurrency:with-lock (lock) (push (list m p) seen))))))
      (unwind-protect
           (progn
             (write-line "{\"jsonrpc\":\"2.0\",\"method\":\"early\",\"params\":1}" out)
             (finish-output out)
             (sleep 0.2)
             (ok (null (stack-concurrency:with-lock (lock) seen)) "nothing handled before start")
             (ok (eq tx (rpc-backend-stdio:start-stdio-rpc-transport tx)))
             (ok (%wait-until (lambda () (stack-concurrency:with-lock (lock) seen))))
             (ok (equal '(("early" 1)) (stack-concurrency:with-lock (lock) seen)) "handled after start")
             (ok (eq tx (rpc-backend-stdio:start-stdio-rpc-transport tx)) "idempotent"))
        (close out)
        (rpc-backend-stdio:close-stdio-rpc-transport tx)))))

(deftest start-reader-on-pair
  (multiple-value-bind (server client)
      (rpc-backend-stdio:make-stdio-rpc-pair :start-reader nil
                                             :on-notification (lambda (m p) (declare (ignore m p))))
    (unwind-protect
         (let ((thread (stack-concurrency:make-thread
                        (lambda () (ignore-errors (rpc-protocol:rpc-serve (lambda (m p) (declare (ignore m)) p)
                                                                           :transport server)))
                        :name "start-pair-serve")))
           (rpc-backend-stdio:start-stdio-rpc-transport client)
           (ok (equal "hi" (rpc-protocol:rpc-call "echo" "hi" :transport client :timeout 5)))
           (rpc-backend-stdio:close-stdio-rpc-transport client)
           (ok (%join thread 5)))
      (rpc-backend-stdio:close-stdio-rpc-transport client))))

(deftest start-launches-the-command-child
  #-sbcl (skip "the child is started with SBCL")
  #+sbcl
  (let ((tx (rpc-backend-stdio:make-stdio-rpc-transport :command (%child-argv) :error-output nil)))
    (unwind-protect
         (progn
           (ok (null (rpc-backend-stdio:stdio-rpc-transport-process tx)) "not launched yet")
           (rpc-backend-stdio:start-stdio-rpc-transport tx)
           (let ((proc (rpc-backend-stdio:stdio-rpc-transport-process tx)))
             (ok proc "launched before any call")
             (ok (integerp (process-protocol:process-pid proc)) "its pid"))
           (ok (equal "hi" (rpc-protocol:rpc-call "echo" "hi" :transport tx :timeout 120))))
      (rpc-backend-stdio:close-stdio-rpc-transport tx :force t))))

(deftest start-fails-fast-on-a-bad-command
  (let ((tx (rpc-backend-stdio:make-stdio-rpc-transport
             :command (list (format nil "no-such-program-~36r" (random (expt 36 8) (make-random-state t))))
             :error-output nil)))
    (unwind-protect
         (ok (signals (rpc-backend-stdio:start-stdio-rpc-transport tx) 'error))
      (rpc-backend-stdio:close-stdio-rpc-transport tx :force t))))

(deftest start-after-close
  (let ((tx (rpc-backend-stdio:make-stdio-rpc-transport :command '("x"))))
    (rpc-backend-stdio:close-stdio-rpc-transport tx)
    (ok (signals (rpc-backend-stdio:start-stdio-rpc-transport tx)
                 'rpc-backend-stdio:stdio-rpc-peer-closed))))
