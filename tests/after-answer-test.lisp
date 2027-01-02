(in-package #:rpc-backend-stdio/tests)

;;; 0.10.0 (#50): a handler that has something to send after its answer, and one that
;;; asks whether its peer is still there.

(defun %kinds (messages)
  (mapcar (lambda (message) (or (gethash "method" message) (gethash "id" message))) messages))

(deftest-parametrize after-answer-follows-the-answer
    ((dispatch) (:reader) (:serial) (:concurrent))
  (let ((transport nil))
    (with-raw-peer (client peer-in peer-out
                    :dispatch dispatch
                    :on-request
                    (lambda (method params)
                      (declare (ignore params))
                      (dolist (name '("one" "broken" "two"))
                        (let ((name name))
                          (rpc-backend-stdio:stdio-rpc-after-answer
                           (lambda ()
                             (when (equal name "broken") (error "no"))
                             (rpc-protocol:rpc-notify name nil :transport transport)))))
                      (when (equal method "fails") (error "no"))
                      method))
      (setf transport client)
      (%peer-send peer-out (rpc-protocol:encode-request "new" nil :id 1))
      (ok (equal '(1 "one" "two") (%kinds (%messages-within peer-in 3))))
      (testing "an answer that is an error is one"
        (%peer-send peer-out (rpc-protocol:encode-request "fails" nil :id 2))
        (ok (equal '(2 "one" "two") (%kinds (%messages-within peer-in 3))))))))

(deftest-parametrize after-answer-of-a-server
    ((dispatch) (:reader) (:serial) (:concurrent))
  (with-served (transport peer-in peer-out
                (lambda (method params)
                  (declare (ignore params))
                  (rpc-backend-stdio:stdio-rpc-after-answer
                   (lambda () (rpc-protocol:rpc-notify "after" nil :transport transport)))
                  method)
                :dispatch dispatch)
    (%peer-send peer-out (rpc-protocol:encode-request "new" nil :id 1))
    (ok (equal '(1 "after") (%kinds (%messages-within peer-in 2))))
    (testing "a batch has one answer"
      (%peer-send peer-out (format nil "[~a,~a]" (rpc-protocol:encode-request "a" nil :id 2)
                                   (rpc-protocol:encode-request "b" nil :id 3)))
      (let ((messages (%messages-within peer-in 3)))
        (ok (= 2 (length (first messages))))
        (ok (equal '("after" "after") (%kinds (rest messages))))))))

(deftest after-answer-outside-of-a-request-is-now
  (let ((called nil))
    (ok (rpc-backend-stdio:stdio-rpc-after-answer (lambda () (setf called t))))
    (ok called)))

(deftest a-handler-learns-that-the-peer-is-gone
  (let ((transport nil) (before :unasked) (after nil))
    (with-raw-peer (client peer-in peer-out
                    :dispatch :concurrent
                    :on-request (lambda (method params)
                                  (declare (ignore params))
                                  (setf before (rpc-backend-stdio:stdio-rpc-transport-peer-closed-p transport))
                                  (close peer-out)
                                  (setf after (loop repeat 500
                                                    thereis (rpc-backend-stdio:stdio-rpc-transport-peer-closed-p transport)
                                                    do (sleep 0.01)))
                                  method))
      (setf transport client)
      (%peer-send peer-out (rpc-protocol:encode-request "long" nil :id 1))
      (ok (rpc-backend-stdio:stdio-rpc-transport-wait-closed client :timeout 10))
      (ok (null before))
      (ok (eq t after) "while the handler ran"))))
