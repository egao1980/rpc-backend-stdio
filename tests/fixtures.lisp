(in-package #:rpc-backend-stdio/tests)

(defun %run-cleanups (cell)
  "Run the thunks in CELL's car, newest first; an error in one still runs the rest."
  (when (car cell)
    (unwind-protect (funcall (pop (car cell)))
      (%run-cleanups cell))))

(deffixture cleanups ()
  "A place to register teardown with %DEFER, run newest first."
  (let ((cell (list '())))
    (yield cell)
    (%run-cleanups cell)))

(defun %defer (cleanups object function)
  "Call FUNCTION on OBJECT when CLEANUPS is torn down. → OBJECT."
  (push (lambda () (funcall function object)) (car cleanups))
  object)

(defun %close-pipe (stream)
  (ignore-errors (close stream)))

(defmacro with-served ((transport peer-in peer-out handler &rest keys) &body body)
  "Run RPC-SERVE HANDLER for TRANSPORT (visible to HANDLER) on a thread over a
pipe pair; KEYS go to MAKE-STDIO-RPC-TRANSPORT. The peer writes to PEER-OUT and
reads PEER-IN. Teardown closes PEER-OUT, which ends the loop."
  (let ((s-in (gensym)) (s-out (gensym)) (cleanups (gensym)))
    `(with-fixture (,cleanups cleanups)
       (multiple-value-bind (,s-in ,peer-out) (rpc-backend-stdio:make-stdio-pipe)
         (multiple-value-bind (,peer-in ,s-out) (rpc-backend-stdio:make-stdio-pipe)
           (declare (ignorable ,peer-in))
           (let ((,transport (rpc-backend-stdio:make-stdio-rpc-transport
                              :input ,s-in :output ,s-out ,@keys)))
             (%defer ,cleanups
                     (stack-concurrency:make-thread
                      (lambda ()
                        (handler-case (rpc-protocol:rpc-serve ,handler :transport ,transport)
                          (serious-condition () :escaped)))
                      :name "test serve")
                     (lambda (thread) (%join thread 10)))
             (%defer ,cleanups ,peer-out #'%close-pipe)
             ,@body))))))
