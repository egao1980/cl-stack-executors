(in-package #:cl-stack-executors)

(define-condition executor-error (error)
  ((executor :initarg :executor :reader executor-error-executor :initform nil)
   (message :initarg :message :reader executor-error-message :initform nil))
  (:report (lambda (c s)
             (format s "~@[~A~%~]executor=~S"
                     (executor-error-message c)
                     (executor-error-executor c)))))

(define-condition executor-shutdown-error (executor-error) ())

(define-condition thread-pool-saturated (executor-error) ()
  (:documentation "Every thread a pool may have is in a blocking section while
a task is queued, so no thread is left to run it. Signalled where that comes
about: on entry to a section (CALL-BLOCKING, and the waits on futures) or by
EXECUTOR-SUBMIT. Restart CONTINUE goes on anyway: right when the sections wait
for something other than the pool's own queue."))

(define-condition future-timeout (executor-error)
  ((future :initarg :future :reader future-timeout-future :initform nil)
   (seconds :initarg :seconds :reader future-timeout-seconds :initform nil))
  (:documentation "A wait on a future ran out of time (Python TimeoutError).
Signalled by FUTURE-VALUE, FUTURE-CONDITION and AS-COMPLETED with restarts
KEEP-WAITING (&optional seconds; NIL = no limit), GIVE-UP (return NIL) and
USE-VALUE. The future is left as it is."))

(define-condition future-cancelled (executor-error)
  ((future :initarg :future :reader future-cancelled-future :initform nil))
  (:documentation "Waited on a cancelled future (Python CancelledError).
Signalled by FUTURE-VALUE with a USE-VALUE restart."))
