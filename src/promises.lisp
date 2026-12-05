(in-package #:cl-stack-executors/promises)

;;; Futures → event-protocol (Blackbird) promises. Secondary system so the
;;; core keeps only bordeaux-threads.

(defun %settle-promise (future resolve reject)
  "Settle a promise from the final FUTURE. Runs on the loop thread."
  (ecase (future-state future)
    (:done (apply resolve (multiple-value-list (future-value future))))
    (:failed (funcall reject (future-condition future)))
    (:cancelled (funcall reject (make-condition 'future-cancelled
                                                :future future
                                                :message "future was cancelled")))))

(defun future-promise (future loop &key (backend event-protocol:*event-backend*))
  "Blackbird promise settled on LOOP (through EVENT-PROTOCOL:WAKE-CALL) when
FUTURE finishes: resolved with the task's values, rejected with the task's
condition (the same object), or with FUTURE-CANCELLED when it was cancelled.
Await it with EVENT-PROTOCOL/PROMISES:AWAIT. Blackbird is not thread-safe:
the finishing thread only queues the settle on LOOP. If WAKE-CALL fails
there, the error is warned and the promise stays pending."
  (check-type future future)
  (unless backend
    (error 'event-protocol:event-error
           :message "future-promise: pass :backend or bind *event-backend*"))
  (blackbird:create-promise
   (lambda (resolve reject)
     (future-add-done-callback
      future
      (lambda (f)
        (event-protocol:wake-call backend loop
                                  (lambda () (%settle-promise f resolve reject))))))))

(defun submit-promise (executor loop thunk &key (backend event-protocol:*event-backend*))
  "(FUTURE-PROMISE (EXECUTOR-SUBMIT EXECUTOR THUNK) LOOP :BACKEND BACKEND).
EVENT-PROTOCOL/PROMISES:SUBMIT-PROMISE (loop thunk &key executor) is the
loop-first variant; pass it (EXECUTOR-RUNNER pool) as :EXECUTOR."
  (check-type executor executor)
  (check-type thunk function)
  (future-promise (executor-submit executor thunk) loop :backend backend))
