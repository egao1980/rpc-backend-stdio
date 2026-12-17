(in-package #:rpc-backend-stdio/tests)

;;; 0.7.0: :MAX-CONCURRENT and :MAX-LINE-BYTES (#31), one :COMMAND launch
;;; for overlapping first calls (#32), the shared JSON-RPC checks of
;;; rpc-protocol-json 0.2.0 (#33). Helpers are in peer-test.lisp,
;;; barrier-test.lisp and serve-dispatch-test.lisp.

;;; #32: a process backend whose "child" is a thread serving echo on
;;; in-memory pipes, counting launches.

(defclass %pipe-process (process-protocol:process-handle)
  ((stdin :initarg :stdin :reader %pipe-process-stdin)
   (stdout :initarg :stdout :reader %pipe-process-stdout)
   (thread :initarg :thread :accessor %pipe-process-thread)))

(defclass %counting-backend (process-protocol:process-backend)
  ((launches :initform 0 :accessor %launches)
   (handles :initform '() :accessor %handles)
   (lock :initform (stack-concurrency:make-lock) :reader %lock)))

(defmethod process-protocol:backend-launch ((backend %counting-backend) command &key &allow-other-keys)
  (declare (ignore command))
  (stack-concurrency:with-lock ((%lock backend)) (incf (%launches backend)))
  ;; a launch takes a while: overlapping first calls meet here
  (sleep 0.1)
  (multiple-value-bind (child-in parent-out) (rpc-backend-stdio:make-stdio-pipe)
    (multiple-value-bind (parent-in child-out) (rpc-backend-stdio:make-stdio-pipe)
      (let* ((tx (rpc-backend-stdio:make-stdio-rpc-transport :input child-in :output child-out))
             (handle (make-instance '%pipe-process :stdin parent-out :stdout parent-in)))
        (setf (%pipe-process-thread handle)
              (stack-concurrency:make-thread
               (lambda ()
                 (ignore-errors (rpc-protocol:rpc-serve (lambda (m p) (declare (ignore m)) p)
                                                        :transport tx))
                 (ignore-errors (close child-out)))
               :name "limits-test child"))
        (stack-concurrency:with-lock ((%lock backend)) (push handle (%handles backend)))
        handle))))

(defmethod process-protocol:process-stdin ((h %pipe-process)) (%pipe-process-stdin h))
(defmethod process-protocol:process-stdout ((h %pipe-process)) (%pipe-process-stdout h))
(defmethod process-protocol:process-stderr ((h %pipe-process)) nil)
(defmethod process-protocol:process-pid ((h %pipe-process)) nil)
(defmethod process-protocol:process-exit-code ((h %pipe-process))
  (if (stack-concurrency:thread-alive-p (%pipe-process-thread h)) nil 0))
(defmethod process-protocol:process-alive-p ((h %pipe-process))
  (stack-concurrency:thread-alive-p (%pipe-process-thread h)))
(defmethod process-protocol:process-wait ((h %pipe-process) &key timeout)
  (if (%join (%pipe-process-thread h) (or timeout 10))
      0
      (error 'process-protocol:process-timeout-error :timeout timeout :process h)))
(defmethod process-protocol:process-kill ((h %pipe-process) &key force tree)
  (declare (ignore force tree))
  (ignore-errors (close (%pipe-process-stdin h)))
  t)

(deftest command-launches-once-for-overlapping-first-calls
  (let* ((backend (make-instance '%counting-backend))
         (tx (rpc-backend-stdio:make-stdio-rpc-transport :command '("fake-child")))
         (results (make-array 8 :initial-element nil))
         (threads (loop for i below 8
                        collect (let ((i i))
                                  (stack-concurrency:make-thread
                                   (lambda ()
                                     (let ((process-protocol:*process-backend* backend))
                                       (setf (aref results i)
                                             (handler-case (rpc-protocol:rpc-call "echo" i :transport tx
                                                                                            :timeout 10)
                                               (error (e) (list :error (princ-to-string e)))))))
                                   :name "limits-test caller")))))
    (unwind-protect
         (progn
           (ok (every #'%join threads) "every caller returned")
           (ok (= 1 (%launches backend)) (format nil "one launch, got ~d" (%launches backend)))
           (ok (equalp results #(0 1 2 3 4 5 6 7)) (format nil "each call answered: ~s" results)))
      (let ((process-protocol:*process-backend* backend))
        (rpc-backend-stdio:close-stdio-rpc-transport tx :timeout 2 :grace 1))
      (dolist (h (%handles backend))
        (ignore-errors (close (%pipe-process-stdin h)))))))

;;; #31: at most :MAX-CONCURRENT request handlers at once; the rest wait.

(defun %peak-handler (seconds)
  "→ (values handler peak-fn): HANDLER sleeps SECONDS and tracks how many run at once."
  (let ((now 0) (peak 0) (lock (stack-concurrency:make-lock)))
    (values (lambda (m p)
              (declare (ignore m))
              (stack-concurrency:with-lock (lock) (setf peak (max peak (incf now))))
              (unwind-protect (sleep seconds)
                (stack-concurrency:with-lock (lock) (decf now)))
              p)
            (lambda () (stack-concurrency:with-lock (lock) peak)))))

(deftest serve-concurrent-caps-request-threads
  (multiple-value-bind (handler peak) (%peak-handler 0.1)
    (with-serving (peer-in peer-out handler :dispatch :concurrent :max-concurrent 4)
      (loop for i from 1 to 40
            do (%peer-send peer-out (rpc-protocol:encode-request "slow" i :id i)))
      (let ((answers (%messages-within peer-in 40 10)))
        (ok (= 40 (length answers)) (format nil "all answered, got ~d" (length answers)))
        (ok (equal (loop for i from 1 to 40 collect i)
                   (sort (mapcar (lambda (m) (gethash "result" m)) answers) #'<)))
        (ok (<= (funcall peak) 4) (format nil "at most 4 at once, saw ~d" (funcall peak)))
        (ok (> (funcall peak) 1) "still concurrent")))))

(deftest client-concurrent-caps-request-threads
  (multiple-value-bind (handler peak) (%peak-handler 0.1)
    (with-raw-peer (client peer-in peer-out :dispatch :concurrent :max-concurrent 3
                                            :on-request handler)
      (loop for i from 1 to 20
            do (%peer-send peer-out (rpc-protocol:encode-request "slow" i :id i)))
      (let ((answers (%messages-within peer-in 20 10)))
        (ok (= 20 (length answers)) (format nil "all answered, got ~d" (length answers)))
        (ok (<= (funcall peak) 3) (format nil "at most 3 at once, saw ~d" (funcall peak)))))))

(deftest max-concurrent-is-checked
  (ok (signals (rpc-backend-stdio:make-stdio-rpc-transport :max-concurrent 0) 'type-error))
  (ok (signals (rpc-backend-stdio:make-stdio-rpc-transport :max-line-bytes -1) 'type-error))
  (ok (eql 32 (rpc-backend-stdio:stdio-rpc-transport-max-concurrent
               (rpc-backend-stdio:make-stdio-rpc-transport)))
      "default 32"))

;;; #31: a line past :MAX-LINE-BYTES is answered -32700 as soon as it passes
;;; the limit (it is not read whole), and its rest is skipped.

(deftest-parametrize long-line-refused-before-its-end
    ((dispatch) :ids ("reader" "concurrent")
     (:reader) (:concurrent))
  (with-serving (peer-in peer-out (lambda (m p) (declare (ignore m)) p)
                 :dispatch dispatch :max-line-bytes 1024)
    (write-string (make-string 4096 :initial-element #\x) peer-out)
    (finish-output peer-out)
    (let ((first (%message-within peer-in 5)))
      (ok (eql rpc-protocol:+parse-error+ (%error-code first)) "refused before the LF came")
      (ok (%null-id-p first)))
    (%peer-send peer-out (make-string 4096 :initial-element #\y))
    (%peer-send peer-out (rpc-protocol:encode-request "echo" "after" :id 9))
    (let ((next (%message-within peer-in 5)))
      (ok (equal "after" (and next (gethash "result" next)))
          "the rest of the long line is skipped, the next line is served"))))

(deftest multibyte-lines-count-octets
  ;; 300 three-octet characters are 900 octets: over a 512-octet limit.
  (with-serving (peer-in peer-out (lambda (m p) (declare (ignore m)) p) :max-line-bytes 512)
    (%peer-send peer-out (rpc-protocol:encode-request "echo" (make-string 300 :initial-element (code-char #x20AC)) :id 1))
    (ok (eql rpc-protocol:+parse-error+ (%error-code (%message-within peer-in 5))))
    (%peer-send peer-out (rpc-protocol:encode-request "echo" (make-string 100 :initial-element (code-char #x20AC)) :id 2))
    (ok (eql 2 (gethash "id" (%message-within peer-in 5))) "300 octets pass")))

;;; #33: rpc-protocol-json's checks and replies.

(deftest handler-errors-hide-their-text
  (let ((out (%serve-lines (lambda (m p) (declare (ignore m p)) (error "secret /etc/passwd"))
                           (rpc-protocol:encode-request "x" nil :id 1))))
    (ok (eql rpc-protocol:+internal-error+ (%error-code (%nth 0 out))))
    (ok (equal "internal error" (gethash "message" (gethash "error" (%nth 0 out)))))))

(deftest bad-reply-is-an-rpc-error
  (with-raw-peer (client peer-in peer-out)
    (let* ((outcome nil)
           (thread (stack-concurrency:make-thread
                    (lambda ()
                      (setf outcome (handler-case (rpc-protocol:rpc-call "x" nil :transport client :timeout 2)
                                      (rpc-protocol:rpc-error () :rpc-error)
                                      (error (e) (list :other (type-of e))))))
                    :name "limits-test call")))
      (read-line peer-in)
      (%peer-send peer-out "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":\"boom\"}")
      (%join thread 5)
      (ok (eq :rpc-error outcome) (format nil "got ~s" outcome)))))
