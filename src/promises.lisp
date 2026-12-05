(in-package #:cl-stack-executors/promises)

;;; Futures → event-protocol (Blackbird) promises. Secondary system so the
;;; core keeps only bordeaux-threads. Contract stubs (cl-stack-executors#2).

(defun future-promise (future loop &key (backend event-protocol:*event-backend*))
  "Blackbird promise settled on LOOP (through EVENT-PROTOCOL:WAKE-CALL) when
FUTURE finishes: resolved with the task's values, rejected with the task's
condition (the same object), or with FUTURE-CANCELLED when it was cancelled.
Await it with EVENT-PROTOCOL/PROMISES:AWAIT."
  (declare (ignorable loop))
  (check-type future future)
  (unless backend
    (error 'event-protocol:event-error
           :message "future-promise: pass :backend or bind *event-backend*"))
  (error "~S is not implemented yet (cl-stack-executors#2)" 'future-promise))

(defun submit-promise (executor loop thunk &key (backend event-protocol:*event-backend*))
  "(FUTURE-PROMISE (EXECUTOR-SUBMIT EXECUTOR THUNK) LOOP :BACKEND BACKEND).
EVENT-PROTOCOL/PROMISES:SUBMIT-PROMISE (loop thunk &key executor) is the
loop-first variant; pass it (EXECUTOR-RUNNER pool) as :EXECUTOR."
  (check-type executor executor)
  (check-type thunk function)
  (future-promise (executor-submit executor thunk) loop :backend backend))
