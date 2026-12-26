(in-package #:rpc-backend-stdio/tests)

;;; 0.6.0 (#22): the server loop (RPC-SERVE) honours :DISPATCH, and a
;;; SERIOUS-CONDITION in a handler (stack exhaustion) is answered with -32603
;;; instead of ending the process. Every read has a deadline, so a server
;;; that serializes fails a test instead of hanging the suite.

(defmacro with-serving ((peer-in peer-out handler &rest keys) &body body)
  "Run RPC-SERVE HANDLER on a thread over a pipe pair; KEYS go to
MAKE-STDIO-RPC-TRANSPORT (e.g. :DISPATCH). The peer writes requests to
PEER-OUT and reads the answers from PEER-IN. → BODY's values; the peer's
EOF ends the loop."
  (let ((s-in (gensym)) (s-out (gensym)) (tx (gensym)) (thread (gensym)))
    `(multiple-value-bind (,s-in ,peer-out) (rpc-backend-stdio:make-stdio-pipe)
       (multiple-value-bind (,peer-in ,s-out) (rpc-backend-stdio:make-stdio-pipe)
         (let* ((,tx (rpc-backend-stdio:make-stdio-rpc-transport :input ,s-in :output ,s-out ,@keys))
                (,thread (stack-concurrency:make-thread (lambda ()
                                                          (handler-case (rpc-protocol:rpc-serve ,handler :transport ,tx)
                                                            (serious-condition () :escaped)))
                                          :name "serve-dispatch-test serve")))
           (unwind-protect (progn ,@body)
             (ignore-errors (close ,peer-out))
             (%join ,thread 10)))))))

(defun %deep (n)
  (declare (optimize (debug 2)) (notinline %deep))
  (1+ (%deep (1+ n))))

(defun %exhausting-handler (method params)
  (cond ((equal method "deep") (%deep 0))
        (t params)))

(defmacro %unless-ecl-stack-overflow (&body body)
  "BODY, except on ECL: a stack overflow in a non-main thread kills the ECL
26.5.5 image (SIGILL) before any STORAGE-CONDITION (rpc-backend-stdio#29)."
  #+ecl (declare (ignore body))
  #+ecl '(skip "ECL: stack overflow in a thread kills the image (#29)")
  #-ecl `(progn ,@body))

(defun %gate ()
  "→ (values open-fn wait-fn): WAIT-FN blocks until OPEN-FN ran, up to
SECONDS; → T when opened."
  (let ((open nil) (lock (stack-concurrency:make-lock)))
    (values (lambda () (stack-concurrency:with-lock (lock) (setf open t)))
            (lambda (seconds)
              (%wait-until (lambda () (stack-concurrency:with-lock (lock) open)) :timeout seconds)))))

(deftest serve-concurrent-answers-a-fast-request-before-a-slow-one
  (multiple-value-bind (open wait) (%gate)
    (with-serving (peer-in peer-out
                   (lambda (m p)
                     (declare (ignore p))
                     (if (equal m "slow")
                         ;; waits for the fast request; a serial loop never runs it
                         (if (funcall wait 3) "slow done" "slow gave up")
                         (progn (funcall open) "fast")))
                   :dispatch :concurrent)
      (%peer-send peer-out (rpc-protocol:encode-request "slow" nil :id 1))
      (%peer-send peer-out (rpc-protocol:encode-request "fast" nil :id 2))
      (let ((answers (%messages-within peer-in 2 5)))
        (ok (equal '(2 1) (%ids answers)) (format nil "the fast answer first: ~s" (%ids answers)))
        (ok (equal "slow done" (gethash "result" (second answers)))
            "the slow request saw the fast one run")))))

(deftest serve-dispatch-keyword-overrides-the-transport
  (multiple-value-bind (open wait) (%gate)
    (let* ((handler (lambda (m p)
                      (declare (ignore p))
                      (if (equal m "slow")
                          (if (funcall wait 3) "slow done" "slow gave up")
                          (progn (funcall open) "fast")))))
      (multiple-value-bind (s-in peer-out) (rpc-backend-stdio:make-stdio-pipe)
        (multiple-value-bind (peer-in s-out) (rpc-backend-stdio:make-stdio-pipe)
          (let* ((tx (rpc-backend-stdio:make-stdio-rpc-transport :input s-in :output s-out))
                 (thread (stack-concurrency:make-thread
                          (lambda ()
                            (rpc-protocol:backend-rpc-serve tx handler :dispatch :concurrent)))))
            (unwind-protect
                 (progn
                   (%peer-send peer-out (rpc-protocol:encode-request "slow" nil :id 1))
                   (%peer-send peer-out (rpc-protocol:encode-request "fast" nil :id 2))
                   (ok (equal '(2 1) (%ids (%messages-within peer-in 2 5)))))
              (ignore-errors (close peer-out))
              (%join thread 10))))))))

(deftest serve-default-stays-serial
  (let ((log '()) (lock (stack-concurrency:make-lock)))
    (with-serving (peer-in peer-out
                   (lambda (m p)
                     (declare (ignore p))
                     (when (equal m "slow") (sleep 0.3))
                     (stack-concurrency:with-lock (lock) (push m log))
                     m))
      (%peer-send peer-out (rpc-protocol:encode-request "slow" nil :id 1))
      (%peer-send peer-out (rpc-protocol:encode-request "fast" nil :id 2))
      (ok (equal '(1 2) (%ids (%messages-within peer-in 2 5))))
      (ok (equal '("fast" "slow") (stack-concurrency:with-lock (lock) log))))))

(deftest serve-concurrent-sees-a-cancel-notification-while-a-request-runs
  (multiple-value-bind (open wait) (%gate)
    (with-serving (peer-in peer-out
                   (lambda (m p)
                     (declare (ignore p))
                     (cond ((equal m "cancel") (funcall open) nil)
                           (t (if (funcall wait 3) "cancelled" "ran out"))))
                   :dispatch :concurrent)
      (%peer-send peer-out (rpc-protocol:encode-request "work" nil :id 1))
      (%peer-send peer-out (%notification "cancel"))
      (let ((r (%message-within peer-in 5)))
        (ok (equal "cancelled" (and r (gethash "result" r))))))))

(deftest serve-concurrent-notifications-in-order
  (let ((seen '()) (lock (stack-concurrency:make-lock)))
    (with-serving (peer-in peer-out
                   (lambda (m p)
                     (if (equal m "note")
                         (progn (when (eql p 1) (sleep 0.2)) ; the first is slow
                                (stack-concurrency:with-lock (lock) (push p seen))
                                nil)
                         (stack-concurrency:with-lock (lock) (reverse seen))))
                   :dispatch :concurrent)
      (loop for i from 1 to 5 do (%peer-send peer-out (%notification "note" i)))
      (ok (%wait-until (lambda () (stack-concurrency:with-lock (lock) (= 5 (length seen)))) :timeout 5))
      (ok (equal '(1 2 3 4 5) (stack-concurrency:with-lock (lock) (reverse seen))))
      (ok (null (%message-within peer-in 0.3)) "notifications get no answer"))))

(deftest serve-concurrent-barrier-holds-pipelined-messages
  (let ((initialized nil))
    (with-serving (peer-in peer-out
                   (lambda (m p)
                     (declare (ignore p))
                     (cond ((equal m "init") (sleep 0.3) (setf initialized t) "ready")
                           (t (if initialized "after init" "before init"))))
                   :dispatch :concurrent :barrier-methods '("init"))
      (%peer-send peer-out (rpc-protocol:encode-request "init" nil :id 1))
      (%peer-send peer-out (rpc-protocol:encode-request "work" nil :id 2))
      (let ((answers (%messages-within peer-in 2 5)))
        (ok (equal '(1 2) (%ids answers)))
        (ok (equal "after init" (gethash "result" (second answers))))))))

(deftest serve-concurrent-batch-is-one-line
  (with-serving (peer-in peer-out #'%echo :dispatch :concurrent)
    (%peer-send peer-out (format nil "[~a,~a,~a]"
                                 (rpc-protocol:encode-request "echo" "a" :id 1)
                                 (%notification "echo" "n")
                                 (rpc-protocol:encode-request "echo" "b" :id 2)))
    (let ((r (%message-within peer-in 5)))
      (ok (and (vectorp r) (not (stringp r)) (= 2 (length r))) "one array line")
      (ok (equal '(1 2) (and (vectorp r) (map 'list (lambda (m) (gethash "id" m)) r)))))))

(deftest serve-concurrent-waits-for-handlers-at-eof
  (let* ((in (make-string-input-stream
              (format nil "~a~%~a~%"
                      (rpc-protocol:encode-request "slow" nil :id 1)
                      (rpc-protocol:encode-request "fast" nil :id 2))))
         (out (make-string-output-stream))
         (tx (rpc-backend-stdio:make-stdio-rpc-transport :input in :output out
                                                          :dispatch :concurrent)))
    (rpc-protocol:rpc-serve (lambda (m p)
                              (declare (ignore p))
                              (when (equal m "slow") (sleep 0.3))
                              m)
                            :transport tx)
    (let ((lines (with-input-from-string (s (get-output-stream-string out))
                   (loop for line = (read-line s nil) while line
                         collect (rpc-protocol:decode-message line)))))
      (ok (equal '(2 1) (%ids lines)) "both answered before serve returned"))))

(deftest serve-concurrent-handler-calls-the-peer
  (multiple-value-bind (s-in peer-out) (rpc-backend-stdio:make-stdio-pipe)
    (multiple-value-bind (peer-in s-out) (rpc-backend-stdio:make-stdio-pipe)
      (let* ((tx (rpc-backend-stdio:make-stdio-rpc-transport :input s-in :output s-out
                                                             :dispatch :concurrent))
             (thread (stack-concurrency:make-thread
                      (lambda ()
                        (rpc-protocol:rpc-serve
                         (lambda (m p)
                           (declare (ignore m p))
                           (rpc-protocol:rpc-call "ask" nil :transport tx :timeout 5))
                         :transport tx)))))
        (unwind-protect
             (progn
               (%peer-send peer-out (rpc-protocol:encode-request "work" nil :id "w1"))
               (let ((ask (%message-within peer-in 5)))
                 (ok (equal "ask" (and ask (gethash "method" ask))) "the server asks the peer")
                 (when ask
                   (%peer-send peer-out (%response (gethash "id" ask) "yes"))))
               (let ((r (%message-within peer-in 5)))
                 (ok (and r (equal "w1" (gethash "id" r)) (equal "yes" (gethash "result" r))))))
          (ignore-errors (close peer-out))
          (%join thread 10))))))

(defun %answer-to (id answers)
  "The answer with ID, or an empty object: a missing one fails an assertion."
  (or (find id answers :key (lambda (m) (gethash "id" m)) :test #'equal) (%obj)))

(deftest-parametrize serve-answers-stack-exhaustion
    ((dispatch)
     (:reader)
     (:serial)
     (:concurrent))
  (%unless-ecl-stack-overflow
    (with-serving (peer-in peer-out #'%exhausting-handler :dispatch dispatch)
      (%peer-send peer-out (rpc-protocol:encode-request "deep" nil :id 1))
      (%peer-send peer-out (rpc-protocol:encode-request "echo" "alive" :id 2))
      (let ((answers (%messages-within peer-in 2 20)))
        (ok (eql rpc-protocol:+internal-error+ (%error-code (%answer-to 1 answers)))
            "-32603 for the exhausted request")
        (ok (equal "alive" (gethash "result" (%answer-to 2 answers)))
            "the server goes on")))))

(deftest-parametrize client-answers-stack-exhaustion
    ((dispatch)
     (:reader)
     (:serial)
     (:concurrent))
  (%unless-ecl-stack-overflow
    (with-raw-peer (client peer-in peer-out :dispatch dispatch :on-request #'%exhausting-handler)
      (%peer-send peer-out (rpc-protocol:encode-request "deep" nil :id 1))
      (%peer-send peer-out (rpc-protocol:encode-request "echo" "alive" :id 2))
      (let ((answers (%messages-within peer-in 2 20)))
        (ok (eql rpc-protocol:+internal-error+ (%error-code (%answer-to 1 answers))))
        (ok (equal "alive" (gethash "result" (%answer-to 2 answers))))))))

(defun %slow-init-handler (seen lock)
  "A handler that takes 0.3 s on \"init\" and records each method in the cons SEEN."
  (lambda (m p)
    (declare (ignore p))
    (when (equal m "init") (sleep 0.3))
    (stack-concurrency:with-lock (lock) (push m (car seen)))
    m))

(deftest serve-eof-during-a-barrier-dispatches-what-it-held
  ;; 0.6.1 (#24): the input ends while init still runs; the notification and
  ;; the request held behind it run, and RPC-SERVE returns after them.
  (let* ((seen (list nil)) (lock (stack-concurrency:make-lock))
         (in (make-string-input-stream
              (format nil "~{~a~%~}"
                      (list (rpc-protocol:encode-request "init" nil :id 1)
                            (rpc-protocol:encode-notification "note" nil)
                            (rpc-protocol:encode-request "call" nil :id 2)))))
         (out (make-string-output-stream))
         (tx (rpc-backend-stdio:make-stdio-rpc-transport
              :input in :output out :dispatch :concurrent :barrier-methods '("init")))
         (thread (stack-concurrency:make-thread
                  (lambda () (rpc-protocol:rpc-serve (%slow-init-handler seen lock) :transport tx))
                  :name "serve-eof-barrier")))
    (ok (%join thread 5) "rpc-serve returns at EOF")
    (ok (equal '("call" "init" "note")
               (sort (copy-list (stack-concurrency:with-lock (lock) (car seen))) #'string<))
        "every held message ran")
    (let ((answers (with-input-from-string (s (get-output-stream-string out))
                     (loop for line = (read-line s nil) while line
                           collect (rpc-protocol:decode-message line)))))
      (ok (equal '(1 2) (%ids answers)) "init answered, then the held request"))))

(deftest client-eof-during-a-barrier-dispatches-what-it-held
  ;; 0.6.1 (#24): the same on a client's reader.
  (let* ((seen (list nil)) (lock (stack-concurrency:make-lock))
         (handler (%slow-init-handler seen lock))
         (in (make-string-input-stream
              (format nil "~{~a~%~}"
                      (list (rpc-protocol:encode-request "init" nil :id 1)
                            (rpc-protocol:encode-notification "note" nil)))))
         (tx (rpc-backend-stdio:make-stdio-rpc-transport
              :input in :output (make-string-output-stream)
              :dispatch :concurrent :barrier-methods '("init")
              :on-request handler :on-notification handler)))
    (unwind-protect
         (progn
           (ok (rpc-backend-stdio:stdio-rpc-transport-wait-closed tx :timeout 5)
               "wait-closed returns once the held notification ran")
           (ok (equal '("note" "init") (stack-concurrency:with-lock (lock) (car seen)))))
      (rpc-backend-stdio:close-stdio-rpc-transport tx :force t))))
