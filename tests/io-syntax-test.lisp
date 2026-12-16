(in-package #:rpc-backend-stdio/tests)

;;; 0.6.2 (#26): handler threads (dispatcher, :CONCURRENT workers, a client's
;;; reader) see the printer and reader settings of the thread that started
;;; them (RPC-SERVE's caller, or the thread that started a client), as a
;;; :READER handler does, instead of the standard io syntax a new thread gets
;;; (*PRINT-READABLY* T).

(defun %syntax-probe (method params)
  "→ what the handler thread prints: a base-string with ~S, an unreadable
object with ~S (or the error), 255 with ~A."
  (declare (ignore method params))
  (list (format nil "~S" (coerce "abc" 'base-string))
        (handler-case (subseq (format nil "~S" (stack-concurrency:make-lock)) 0 2)
          (error (e) (format nil "error: ~a" (type-of e))))
        (format nil "~A" 255)))

(defun %serve-under-syntax (handler dispatch)
  "RPC-SERVE HANDLER with DISPATCH on a thread that binds *PRINT-READABLY* NIL
and *PRINT-BASE* 16; → the result of one request."
  (multiple-value-bind (s-in peer-out) (rpc-backend-stdio:make-stdio-pipe)
    (multiple-value-bind (peer-in s-out) (rpc-backend-stdio:make-stdio-pipe)
      (let* ((tx (rpc-backend-stdio:make-stdio-rpc-transport
                  :input s-in :output s-out :dispatch dispatch))
             (thread (stack-concurrency:make-thread
                      (lambda ()
                        (let ((*print-readably* nil) (*print-base* 16))
                          (handler-case (rpc-protocol:rpc-serve handler :transport tx)
                            (serious-condition () :escaped))))
                      :name "io-syntax-test serve")))
        (unwind-protect
             (progn
               (%peer-send peer-out (rpc-protocol:encode-request "probe" nil :id 1))
               (let ((answer (%message-within peer-in 5)))
                 (and answer (coerce (gethash "result" answer) 'list))))
          (ignore-errors (close peer-out))
          (%join thread 10))))))

(deftest-parametrize serve-handlers-inherit-io-syntax
    ((dispatch) :ids ("concurrent" "serial" "reader") (:concurrent) (:serial) (:reader))
  (let ((result (%serve-under-syntax #'%syntax-probe dispatch)))
    (ok (equal "\"abc\"" (first result))
        (format nil "~s: ~~S of a base-string: ~s" dispatch (first result)))
    (ok (equal "#<" (second result))
        (format nil "~s: an unreadable object prints: ~s" dispatch (second result)))
    (ok (equal "FF" (third result))
        (format nil "~s: the serving thread's *print-base*: ~s" dispatch (third result)))))

(deftest serve-handler-bindings-override-inherited-syntax
  ;; What mcp-backend-stdio's :BINDINGS does: the handler's own bindings win.
  (let ((result (%serve-under-syntax
                 (lambda (m p)
                   (progv '(*print-base*) '(10) (%syntax-probe m p)))
                 :concurrent)))
    (ok (equal "255" (third result)) (format nil "~s" result))
    (ok (equal "\"abc\"" (first result)))))

(deftest-parametrize client-handlers-inherit-io-syntax
    ((dispatch) :ids ("concurrent" "serial" "reader") (:concurrent) (:serial) (:reader))
  (let ((*print-readably* nil) (*print-base* 16))
    (with-peers (a b :dispatch dispatch :b-request #'%syntax-probe)
      (let ((result (coerce (%call-outcome "probe" nil a) 'list)))
        (ok (equal '("\"abc\"" "#<" "FF") result)
            (format nil "~s: ~s" dispatch result))))))
