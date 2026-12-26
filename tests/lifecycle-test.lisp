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
