(in-package #:rpc-backend-stdio/tests)

;;; 0.9.0: what a serving transport refuses, and how it ends.

(deftest reader-serve-refuses-rpc-call
  ;; #40: the call would start a second reader on the same input.
  (let ((seen 0))
    (with-served (tx peer-in peer-out
                     (lambda (method params)
                       (declare (ignore params))
                       (incf seen)
                       (if (equal method "ask-back")
                           (rpc-protocol:rpc-call "ask" nil :transport tx :timeout 2)
                           "ok")))
      (%peer-send peer-out (rpc-protocol:encode-request "ask-back" nil :id 0))
      (let ((answer (%message-within peer-in 1)))
        (ok (eql rpc-protocol:+internal-error+ (%error-code answer)) "refused at once")
        (ok (eql 0 (and answer (gethash "id" answer))) "nothing was sent to the peer"))
      (loop for id from 1 to 20
            do (%peer-send peer-out (rpc-protocol:encode-request "plain" nil :id id)))
      (let ((answers (%messages-within peer-in 20 5)))
        (ok (= 20 (count "ok" answers :key (lambda (m) (gethash "result" m)) :test #'equal))
            "every later request reaches the handler"))
      (ok (= 21 seen)))))

(deftest reader-serve-refuses-rpc-call-from-another-thread
  (with-served (tx peer-in peer-out #'%echo-handler)
    (%peer-send peer-out (rpc-protocol:encode-request "echo" "up" :id 1))
    (ok (%message-within peer-in 5) "the loop runs")
    (let ((outcome (%call-outcome "ask" nil tx :timeout 2)))
      (ok (typep outcome 'rpc-protocol:rpc-error))
      (ng (typep outcome 'rpc-backend-stdio:stdio-rpc-timeout) "at once, no wait"))
    (%peer-send peer-out (rpc-protocol:encode-request "echo" "still" :id 2))
    (let ((answer (%message-within peer-in 5)))
      (ok (equal "still" (and answer (gethash "result" answer)))))))

(deftest wait-closed-sees-a-reader-serve-end
  (with-served (tx peer-in peer-out #'%echo-handler)
    (%peer-send peer-out (rpc-protocol:encode-request "echo" "up" :id 1))
    (ok (%message-within peer-in 5) "the loop runs")
    (ng (rpc-backend-stdio:stdio-rpc-transport-wait-closed tx :timeout 0.1))
    (%peer-send peer-out (rpc-protocol:encode-request "echo" "still" :id 2))
    (ok (%message-within peer-in 5) "waiting took no input")
    (close peer-out)
    (ok (rpc-backend-stdio:stdio-rpc-transport-wait-closed tx :timeout 5))))

;;; #41: close and the thread that reads or handles.

(defun %serve-to-eof (dispatch)
  "Serve two requests to EOF on this thread. → the transport."
  (let ((input (format nil "~{~a~%~}"
                       (list (rpc-protocol:encode-request "echo" 1 :id 1)
                             (rpc-protocol:encode-request "echo" 2 :id 2)))))
    (rpc-protocol:rpc-serve
     #'%echo-handler
     :transport (rpc-backend-stdio:make-stdio-rpc-transport
                 :input (make-string-input-stream input)
                 :output (make-string-output-stream) :dispatch dispatch))))

(deftest-parametrize close-on-the-serving-thread-is-quick
    ((dispatch) (:reader) (:serial) (:concurrent))
  (let ((tx (%serve-to-eof dispatch))
        (start (get-internal-real-time)))
    (rpc-backend-stdio:close-stdio-rpc-transport tx)
    (ok (< (%elapsed-since start) 0.5))
    (ok (typep (%call-outcome "echo" 1 tx) 'rpc-backend-stdio:stdio-rpc-peer-closed))))

(deftest-parametrize close-leaves-the-former-serving-thread-alone
    ((dispatch) (:serial) (:concurrent))
  (let* ((served (stack-concurrency:make-semaphore))
         (transport nil)
         (thread (stack-concurrency:make-thread
                  (lambda ()
                    (setf transport (%serve-to-eof dispatch))
                    (stack-concurrency:signal-semaphore served)
                    (handler-case (progn (sleep 2.2) :undisturbed)
                      (serious-condition (c) (type-of c)))))))
    (ok (stack-concurrency:wait-on-semaphore served :timeout 10))
    (let ((start (get-internal-real-time)))
      (rpc-backend-stdio:close-stdio-rpc-transport transport)
      (ok (< (%elapsed-since start) 0.5)))
    (ok (eq :undisturbed (stack-concurrency:join-thread thread :timeout 10)))))

(deftest-parametrize a-handler-may-close-its-transport
    ((dispatch) (:reader) (:serial) (:concurrent))
  (let ((client nil) (after nil))
    (with-raw-peer (tx peer-in peer-out :dispatch dispatch
                                        :on-request (lambda (m p)
                                                      (declare (ignore m p))
                                                      (rpc-backend-stdio:close-stdio-rpc-transport client)
                                                      (setf after (get-internal-real-time))
                                                      "done"))
      (setf client tx)
      (let ((start (get-internal-real-time)))
        (%peer-send peer-out (rpc-protocol:encode-request "quit" nil :id 1))
        (ok (%wait-until (lambda () after)) "the handler runs on after close")
        (ok (< (%elapsed-since start) 1) "close did not wait for its own thread")
        (ok (typep (%call-outcome "echo" 1 tx) 'rpc-backend-stdio:stdio-rpc-peer-closed))))))

;;; #42: the peer is gone when a line is written.

(deftest notify-to-a-gone-peer-signals-peer-closed
  (with-raw-peer (client peer-in peer-out)
    (close peer-in)
    (ok (signals (rpc-protocol:rpc-notify "note" nil :transport client)
                 'rpc-backend-stdio:stdio-rpc-peer-closed))
    (ok (signals (rpc-protocol:rpc-notify "note" nil :transport client)
                 'rpc-protocol:rpc-transport-error))))

(deftest notify-on-a-closed-transport-signals-peer-closed
  (with-raw-peer (client peer-in peer-out)
    (rpc-backend-stdio:close-stdio-rpc-transport client)
    (ok (signals (rpc-protocol:rpc-notify "note" nil :transport client)
                 'rpc-backend-stdio:stdio-rpc-peer-closed))))

(deftest-parametrize serve-with-a-gone-client-ends-at-eof
    ((dispatch) (:reader) (:serial) (:concurrent))
  (multiple-value-bind (s-in peer-out) (rpc-backend-stdio:make-stdio-pipe)
    (multiple-value-bind (peer-in s-out) (rpc-backend-stdio:make-stdio-pipe)
      (close peer-in)
      (let ((seen '())
            (tx (rpc-backend-stdio:make-stdio-rpc-transport
                 :input s-in :output s-out :dispatch dispatch :max-line-bytes 200)))
        (%peer-send peer-out (rpc-protocol:encode-request "one" nil :id 1))
        (%peer-send peer-out (make-string 300 :initial-element #\x))
        (%peer-send peer-out (rpc-protocol:encode-notification "two" nil))
        (close peer-out)
        (ok (eq tx (handler-case
                       (rpc-protocol:rpc-serve (lambda (m p) (declare (ignore p)) (push m seen))
                                               :transport tx)
                     (serious-condition (c) (type-of c)))))
        (ok (= 2 (length seen)) "it read on to EOF")))))

;;; #43: a handler's rpc-call answered inside a batch.

(deftest-parametrize a-response-in-a-batch-reaches-the-waiting-call
    ((dispatch with-request)
     (:serial nil)
     (:serial t)
     (:concurrent nil)
     (:concurrent t))
  (with-served (tx peer-in peer-out
                   (lambda (method params)
                     (if (equal method "work")
                         (rpc-protocol:rpc-call "ask" nil :transport tx :timeout 3)
                         params))
                   :dispatch dispatch)
    (%peer-send peer-out (rpc-protocol:encode-request "work" nil :id "w1"))
    (let* ((ask (%message-within peer-in 5))
           (reply (%response (and ask (gethash "id" ask)) "yes")))
      (ok (equal "ask" (and ask (gethash "method" ask))))
      (%peer-send peer-out
                  (format nil "[~a~@[,~a~]]" reply
                          (and with-request (rpc-protocol:encode-request "echo" "also" :id "e1"))))
      (let* ((lines (%messages-within peer-in (if with-request 2 1) 5))
             (single (find-if #'hash-table-p lines))
             (batch (find-if-not #'hash-table-p lines)))
        (ok (equal "yes" (and single (gethash "result" single))))
        (if with-request
            (ok (equal '("also") (map 'list (lambda (m) (gethash "result" m)) batch))
                "the rest of the batch is answered as one line")
            (ok (null batch)))))))

;;; #44: what fails without the peer or the caller seeing why leaves a log line.

(defclass %recording-backend (stack-log:log-backend)
  ((records :initform '() :accessor %records)
   (lock :initform (stack-concurrency:make-lock) :reader %records-lock)))

(defmethod stack-log:backend-log ((backend %recording-backend) level logger-name message
                                  &key fields layout format)
  (declare (ignore logger-name layout format))
  (stack-concurrency:with-lock ((%records-lock backend))
    (push (list* level message fields) (%records backend))))

(defclass %broken-backend (stack-log:log-backend) ())

(defmethod stack-log:backend-log ((backend %broken-backend) level logger-name message
                                  &key fields layout format)
  (declare (ignore level logger-name message fields layout format))
  (error "the sink is full"))

(deffixture log-records ()
  "A function → the records so far, oldest first: (level message . plist)."
  (let ((backend (make-instance '%recording-backend))
        (old-backend stack-log:*log-backend*)
        (old-level stack-log:*log-level*))
    ;; Global values: the lines come from the transport's own threads.
    (setf stack-log:*log-backend* backend
          stack-log:*log-level* :debug)
    (yield (lambda ()
             (stack-concurrency:with-lock ((%records-lock backend))
               (reverse (%records backend)))))
    (setf stack-log:*log-backend* old-backend
          stack-log:*log-level* old-level)))

(defun %records-at (records level)
  (remove level (funcall records) :key #'first :test-not #'eq))

(defun %one-record (records level)
  "The only record at LEVEL once there is one, else NIL."
  (%wait-until (lambda () (%records-at records level)) :timeout 5)
  (let ((found (%records-at records level)))
    (and (= 1 (length found)) (first found))))

(defun %field (record name)
  (getf (cddr record) name))

(deftest-parametrize failing-handlers-leave-one-record
    ((dispatch) (:reader) (:serial) (:concurrent))
  (with-fixture (records log-records)
    (with-served (tx peer-in peer-out #'%echo-handler :dispatch dispatch)
      (%peer-send peer-out (rpc-protocol:encode-request "boom" nil :id 7))
      (ok (eql rpc-protocol:+internal-error+ (%error-code (%message-within peer-in 5)))))
    (let ((record (%one-record records :error)))
      (ok (equal "boom" (%field record :method)))
      (ok (eql 7 (%field record :id)))
      (ok (search "simple-error" (string-downcase (%field record :condition))))))
  (with-fixture (records log-records)
    (with-served (tx peer-in peer-out #'%echo-handler :dispatch dispatch)
      (%peer-send peer-out (rpc-protocol:encode-notification "boom" nil)))
    (let ((record (%one-record records :error)))
      (ok (equal "boom" (%field record :method)))
      (ok (null (%field record :id))))))

(deftest an-rpc-error-answer-is-no-failure
  (with-fixture (records log-records)
    (with-served (tx peer-in peer-out #'%echo-handler)
      (%peer-send peer-out (rpc-protocol:encode-request "nope" nil :id 1))
      (ok (eql rpc-protocol:+method-not-found+ (%error-code (%message-within peer-in 5)))))
    (ok (null (%records-at records :error)))
    (ok (= 1 (count "nope" (%records-at records :debug)
                    :key (lambda (r) (%field r :method)) :test #'equal)))))

(deftest-parametrize a-handler-s-error-text-is-not-logged
    ;; the text of an error can hold the params
    ((level handler)
     (:error (lambda (method params) (error "~a of ~a" method params)))
     (:debug (lambda (method params)
               (error 'rpc-protocol:rpc-error :code -32000
                                              :message (format nil "~a of ~a" method params)))))
  (with-fixture (records log-records)
    (with-served (tx peer-in peer-out handler)
      (%peer-send peer-out (rpc-protocol:encode-request "read" "s3cr3t" :id 7))
      (ok (%message-within peer-in 5) "answered"))
    (let ((record (find "read" (progn (%wait-until (lambda () (%records-at records level)) :timeout 5)
                                 (%records-at records level))
                        :key (lambda (r) (%field r :method)) :test #'equal)))
      (ok (search "error" (string-downcase (%field record :condition))) "the type")
      (ng (search "s3cr3t" (prin1-to-string record))))))

(deftest-parametrize refused-lines-leave-a-record-without-their-text
    ((line code)
     ("{s3cret" rpc-protocol:+parse-error+)
     ("{\"s3cret\":1}" rpc-protocol:+invalid-request+)
     ("[{\"s3cret\":1}]" rpc-protocol:+invalid-request+))
  (flet ((check (records)
           (let ((record (%one-record records :warn)))
             (ok (eql code (%field record :code)))
             (ng (search "s3cret" (prin1-to-string record))))))
    (with-fixture (records log-records)
      (with-raw-peer (client peer-in peer-out :on-notification #'%echo-handler)
        (%peer-send peer-out line)
        (check records)))
    (dolist (dispatch '(:reader :concurrent))
      (with-fixture (records log-records)
        (with-served (tx peer-in peer-out #'%echo-handler :dispatch dispatch)
          (%peer-send peer-out line)
          (check records))))))

(deftest a-late-response-is-a-debug-record
  (with-fixture (records log-records)
    (with-raw-peer (client peer-in peer-out :on-notification #'%echo-handler)
      (%peer-send peer-out (%response 99 "late"))
      (ok (%wait-until (lambda () (find 99 (%records-at records :debug)
                                        :key (lambda (r) (%field r :id))))
                       :timeout 5)))))

(defclass %failing-input (trivial-gray-streams:fundamental-character-input-stream) ())

(defmethod trivial-gray-streams:stream-read-char ((stream %failing-input))
  (error "bad octets"))

(deftest a-read-failure-leaves-a-record
  (with-fixture (records log-records)
    (let ((client (rpc-backend-stdio:make-stdio-rpc-transport
                   :input (make-instance '%failing-input)
                   :output (make-string-output-stream) :on-notification #'%echo-handler)))
      (ok (search "bad octets" (%field (%one-record records :warn) :condition)))
      (rpc-backend-stdio:close-stdio-rpc-transport client))))

(deftest an-unwritten-answer-leaves-a-record
  (with-fixture (records log-records)
    (multiple-value-bind (peer-in s-out) (rpc-backend-stdio:make-stdio-pipe)
      (close peer-in)
      (rpc-protocol:rpc-serve
       #'%echo-handler
       :transport (rpc-backend-stdio:make-stdio-rpc-transport
                   :input (make-string-input-stream
                           (format nil "~a~%" (rpc-protocol:encode-request "echo" 1 :id 5)))
                   :output s-out)))
    (ok (%field (%one-record records :warn) :condition))))

(deftest an-ordinary-close-is-silent
  (with-fixture (records log-records)
    (with-raw-peer (client peer-in peer-out :on-notification #'%echo-handler)
      (ok (null (%records-at records :warn))))
    (ok (null (%records-at records :warn)))
    (ok (null (%records-at records :error)))))

(deftest a-broken-log-sink-does-not-stop-the-server
  (with-fixture (records log-records)
    (declare (ignorable records))
    (setf stack-log:*log-backend* (make-instance '%broken-backend))
    (with-served (tx peer-in peer-out #'%echo-handler)
      (%peer-send peer-out (rpc-protocol:encode-request "boom" nil :id 1))
      (ok (eql rpc-protocol:+internal-error+ (%error-code (%message-within peer-in 5)))))))

(deftest log-lines-name-the-backend-and-stay-off-the-wire
  ;; #46: the logger is this library, whatever *PACKAGE* is. With no log backend
  ;; configured the lines go to standard error; standard output is the wire
  (let* ((wire (make-string-output-stream))
         (errors (make-string-output-stream))
         (stack-log:*log-backend* nil)
         (stack-log:*log-level* :debug)
         (stack-log:*log-layout* :text)
         (*standard-output* wire)
         (*error-output* errors)
         (*package* (find-package '#:common-lisp-user)))
    (rpc-protocol:rpc-serve
     #'%echo-handler
     :transport (rpc-backend-stdio:make-stdio-rpc-transport
                 :input (make-string-input-stream
                         (format nil "~a~%not json~%"
                                 (rpc-protocol:encode-request "boom" nil :id 1)))))
    (flet ((lines (stream)
             (remove "" (uiop:split-string (get-output-stream-string stream)
                                           :separator '(#\Newline))
                     :test #'equal)))
      (let ((logged (lines errors))
            (sent (lines wire)))
        (ok (= 2 (length logged)))
        (ok (search "ERROR RPC-BACKEND-STDIO - " (first logged)))
        (ok (every (lambda (line) (search " RPC-BACKEND-STDIO - " line)) logged))
        (ok (= 2 (length sent)) "the two answers and nothing else")
        (ok (every (lambda (line) (eql 0 (search "{" line))) sent))))))
