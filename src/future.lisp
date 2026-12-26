(in-package #:cl-stack-executors)

;;; Futures — concurrent.futures.Future (cl-stack-executors#2).
;;; States: :pending → :running → :done | :failed; :pending → :cancelled.
;;;
;;; Locks: future lock F, waiter lock W, pool lock P. Every critical section
;;; is a leaf: no thread holds two of them at once. No user code (thunks,
;;; callbacks, handlers of signalled conditions) runs under any lock.

(defclass future ()
  ((lock :initform (cp:make-lock :name "future") :reader %future-lock)
   ;; Moves only by compare-and-set. A move to a final state also holds LOCK,
   ;; and comes after the result is stored: who sees it final needs no lock.
   (state :initform (atomic-protocol:make-atomic-reference :value :pending)
          :reader %future-state-ref)
   (values :initform nil :accessor %future-values)
   (condition :initform nil :accessor %future-condition)
   (callbacks :initform nil :accessor %future-callbacks)
   (thunk :initarg :thunk :initform nil :accessor %future-thunk)
   ;; To wake on settle: semaphores (threads in %AWAIT) and %WAITERs
   ;; (WAIT-ALL, AS-COMPLETED).
   (waiters :initform nil :accessor %future-waiters))
  (:documentation "Result of one task submitted with EXECUTOR-SUBMIT."))

(defun %future-state (future)
  (atomic-protocol:atomic-reference-value (%future-state-ref future)))

(defun %future-move (future from to)
  "Move FUTURE from state FROM to TO. T when this call moved it."
  (atomic-protocol:atomic-reference-compare-and-set
   (%future-state-ref future) from to))

(defun future-p (x) (typep x 'future))

(declaim (inline %final-p))
(defun %final-p (state)
  (member state '(:done :failed :cancelled)))

;;; Deadlines (internal real time; NIL = no limit).

(defun %deadline (seconds)
  (and seconds
       (+ (get-internal-real-time)
          (ceiling (* seconds internal-time-units-per-second)))))

(defun %remaining (deadline)
  "Seconds left until DEADLINE, at least 0. NIL = no limit."
  (and deadline
       (/ (max 0 (- deadline (get-internal-real-time)))
          (float internal-time-units-per-second))))

(defun %expired-p (deadline)
  (and deadline (zerop (%remaining deadline))))

(defvar *worker-pool* nil
  "In a pool thread: the %POOL it belongs to, except inside a blocking section.")

(declaim (ftype (function (function) *) call-blocking)) ; thread-pool.lisp

(defun %wait-wakeup (wakeup deadline)
  "Take a permit of the semaphore WAKEUP. → T, or NIL once DEADLINE passes. In
a pool thread the wait is a blocking section."
  (flet ((wait ()
           (cp:wait-on-semaphore wakeup :timeout (%remaining deadline))))
    (if *worker-pool*
        (call-blocking #'wait)
        (wait))))

;;; Multi-future waiter: one sleeper, notified by settles.

(defstruct (%waiter (:constructor %make-waiter))
  (lock (cp:make-lock :name "future-waiter"))
  (wakeup (cp:make-semaphore :name "future-waiter"))
  (finished '()))

(defun %waiter-note (waiter future)
  (cp:with-lock ((%waiter-lock waiter))
    (push future (%waiter-finished waiter)))
  (cp:signal-semaphore (%waiter-wakeup waiter)))

(defun %waiter-install (waiter futures)
  "Register WAITER on the unfinished FUTURES. → (values done pending)."
  (let ((done '()) (pending '()))
    (dolist (f futures)
      (if (cp:with-lock ((%future-lock f))
            (or (%final-p (%future-state f))
                (progn (push waiter (%future-waiters f)) nil)))
          (push f done)
          (push f pending)))
    (values (nreverse done) (nreverse pending))))

(defun %waiter-uninstall (waiter futures)
  (dolist (f futures)
    (cp:with-lock ((%future-lock f))
      (setf (%future-waiters f)
            (delete waiter (%future-waiters f) :test #'eq)))))

(defun %waiter-take (waiter deadline)
  "Futures finished since the last take, in finish order. NIL on timeout."
  (loop
    (let ((finished (cp:with-lock ((%waiter-lock waiter))
                      (shiftf (%waiter-finished waiter) '()))))
      (cond (finished (return (nreverse finished)))
            ((%expired-p deadline) (return nil))
            (t (%wait-wakeup (%waiter-wakeup waiter) deadline))))))

;;; Settle / start / run.

(defun %run-callback (function future)
  "Call one done callback. A SERIOUS-CONDITION or an ABORT in it is WARNed
and the next callback still runs."
  (when (nth-value 1 (with-simple-restart (abort "Skip done callback ~S." function)
                       (handler-case (funcall function future)
                         (serious-condition (e)
                           (warn "cl-stack-executors: done callback ~S failed: ~A"
                                 function e)))))
    (warn "cl-stack-executors: done callback ~S aborted" function)))

(defun %settle (future from to &optional values condition)
  "Move FUTURE from state FROM to the final state TO. T when this call moved
it. Waiters are woken and callbacks run after the lock is released, in
registration order."
  (let (callbacks waiters)
    (cp:with-lock ((%future-lock future))
      (unless (eq (%future-state future) from)
        (return-from %settle nil))
      (setf (%future-values future) values
            (%future-condition future) condition)
      (unless (%future-move future from to)
        (return-from %settle nil))
      (setf (%future-thunk future) nil
            callbacks (reverse (%future-callbacks future))
            (%future-callbacks future) nil
            waiters (%future-waiters future)
            (%future-waiters future) nil))
    (dolist (w waiters)
      (if (%waiter-p w)
          (%waiter-note w future)
          (cp:signal-semaphore w)))
    (dolist (cb callbacks) (%run-callback cb future))
    t))

(defun %future-try-start (future)
  "Move FUTURE :pending → :running. Its thunk, or NIL when it was cancelled."
  (when (%future-move future :pending :running)
    (shiftf (%future-thunk future) nil)))

(defun %future-run (future)
  "Run FUTURE's thunk unless it was cancelled; store its values or the
SERIOUS-CONDITION it signalled (the same object; Python catches
BaseException). A non-local exit without one (THROW, ABORT, a thread
abort) settles FUTURE :FAILED with an EXECUTOR-ERROR, then the exit goes
on."
  (let ((thunk (%future-try-start future))
        (settled nil))
    (when thunk
      (unwind-protect
           (handler-case (multiple-value-list (funcall thunk))
             (serious-condition (e)
               (setf settled t)
               (%settle future :running :failed nil e))
             (:no-error (vals)
               (setf settled t)
               (%settle future :running :done vals)))
        (unless settled
          (%settle future :running :failed nil
                   (make-condition 'executor-error
                                   :message "task exited non-locally")))))
    future))

;;; Waiting with restarts.

(defun %await (future deadline)
  "True once FUTURE is final; NIL when DEADLINE passes first."
  (flet ((final-p () (%final-p (%future-state future))))
    (cond ((final-p))
          ((%expired-p deadline) nil)
          (t (let ((wakeup (cp:make-semaphore :name "future")) (woken nil))
               (or (cp:with-lock ((%future-lock future))
                     (or (final-p)
                         (progn (push wakeup (%future-waiters future)) nil)))
                   (unwind-protect (setf woken (%wait-wakeup wakeup deadline))
                     (unless woken
                       (%waiter-uninstall wakeup (list future))))
                   (final-p)))))))

(defun %signal-timeout (future seconds)
  "Signal FUTURE-TIMEOUT (no lock held). Returns (values :keep-waiting s),
(values :give-up nil) or (values :use-value v) by the restart taken."
  (restart-case
      (error 'future-timeout
             :future future :seconds seconds
             :message (format nil "future not finished after ~A s" seconds))
    (keep-waiting (&optional seconds)
      :report "Keep waiting (SECONDS more; NIL = no limit)."
      :interactive (lambda ()
                     (format *query-io* "Seconds (NIL = no limit): ")
                     (force-output *query-io*)
                     (list (read *query-io*)))
      (values :keep-waiting seconds))
    (give-up ()
      :report "Stop waiting and return NIL."
      (values :give-up nil))
    (use-value (value)
      :report "Return a value instead."
      :interactive (lambda ()
                     (format *query-io* "Value: ")
                     (force-output *query-io*)
                     (list (read *query-io*)))
      (values :use-value value))))

(defun %wait-or-restart (future timeout)
  "T when FUTURE is final. Otherwise (values NIL x): X from GIVE-UP (NIL) or
USE-VALUE."
  (let ((deadline (%deadline timeout))
        (seconds timeout))
    (loop
      (when (%await future deadline)
        (return t))
      (multiple-value-bind (action arg) (%signal-timeout future seconds)
        (ecase action
          (:keep-waiting (setf seconds arg
                               deadline (%deadline arg)))
          ((:give-up :use-value) (return (values nil arg))))))))

(defun %signal-cancelled (future)
  (restart-case
      (error 'future-cancelled :future future :message "future was cancelled")
    (use-value (value)
      :report "Return a value instead."
      :interactive (lambda ()
                     (format *query-io* "Value: ")
                     (force-output *query-io*)
                     (list (read *query-io*)))
      value)))

(defun %outcome (future)
  "Result of FUTURE, as FUTURE-VALUE gives it. The caller has seen it final
(%AWAIT), and a final future does not change: no lock."
  (multiple-value-bind (state vals c)
      (values (%future-state future)
              (%future-values future)
              (%future-condition future))
    (ecase state
      (:done (values-list vals))
      (:failed
       (restart-case (error c)
         (use-value (value)
           :report "Return a value instead."
           :interactive (lambda ()
                          (format *query-io* "Value: ")
                          (force-output *query-io*)
                          (list (read *query-io*)))
           value)))
      (:cancelled (%signal-cancelled future)))))

(defun future-value (future &key timeout)
  "Wait for FUTURE and return the task's values.
A failed task: re-signal its condition (the same object) with ERROR, inside a
USE-VALUE restart. A cancelled future: signal FUTURE-CANCELLED (USE-VALUE).
TIMEOUT (seconds, NIL = no limit) runs out: signal FUTURE-TIMEOUT with
restarts KEEP-WAITING (&optional seconds), GIVE-UP (return NIL), USE-VALUE."
  (check-type future future)
  (check-type timeout (or null (real 0)))
  (multiple-value-bind (final result) (%wait-or-restart future timeout)
    (if final
        (%outcome future)
        result)))

(defun future-condition (future &key timeout)
  "Wait for FUTURE; return the condition its task failed with, or NIL.
A cancelled future signals FUTURE-CANCELLED. TIMEOUT as in FUTURE-VALUE."
  (check-type future future)
  (check-type timeout (or null (real 0)))
  (multiple-value-bind (final result) (%wait-or-restart future timeout)
    (cond ((not final) result)
          ((future-cancelled-p future) (%signal-cancelled future))
          (t (%future-condition future)))))

;;; Status, cancel, callbacks.

(defun future-state (future)
  "One of :PENDING :RUNNING :DONE :FAILED :CANCELLED."
  (check-type future future)
  (values (%future-state future)))

(defun future-done-p (future)
  "True when FUTURE is :DONE, :FAILED or :CANCELLED."
  (and (%final-p (future-state future)) t))

(defun future-cancelled-p (future)
  "True when FUTURE was cancelled."
  (eq :cancelled (future-state future)))

(defun future-cancel (future)
  "Cancel FUTURE if it has not started. Return T when it is now cancelled
(also when it already was). A running or finished task is left alone and
NIL is returned: running tasks are never interrupted and finish normally."
  (check-type future future)
  (or (%settle future :pending :cancelled)
      (future-cancelled-p future)))

(defun future-add-done-callback (future function)
  "Call FUNCTION with FUTURE once it is done, failed or cancelled: on the
thread that finishes it, or right away when it already is. A
SERIOUS-CONDITION or ABORT in FUNCTION is WARNed and ignored. Returns
FUTURE."
  (check-type future future)
  (check-type function function)
  (when (cp:with-lock ((%future-lock future))
          (or (%final-p (%future-state future))
              (progn (push function (%future-callbacks future)) nil)))
    (%run-callback function future))
  future)

;;; Many futures.

(defun %dedup (futures)
  (remove-duplicates futures :test #'eq :from-end t))

(defun %cancel-all (futures)
  "Cancel the FUTURES that have not started."
  (mapc #'future-cancel futures))

(defun pmap (executor function list &key timeout)
  "Submit (FUNCALL FUNCTION x) for each x of LIST on EXECUTOR; return the
results in LIST order (executor.map). The first failure in LIST order cancels
the futures that have not started, then re-signals as FUTURE-VALUE does
(USE-VALUE gives that item's result and the map goes on; items cancelled
before then signal FUTURE-CANCELLED). TIMEOUT (seconds) is for the whole
call: FUTURE-TIMEOUT on the item waited for (KEEP-WAITING, USE-VALUE for that
item, GIVE-UP cancels the rest and returns NIL). Any non-local exit cancels
the futures that have not started."
  (check-type executor executor)
  (check-type function function)
  (check-type list list)
  (check-type timeout (or null (real 0)))
  (let ((futures '())
        (finished nil))
    (unwind-protect
         (let ((deadline (%deadline timeout))
               (seconds timeout))
           (dolist (x list)
             (push (let ((x x))
                     (executor-submit executor (lambda () (funcall function x))))
                   futures))
           (setf futures (nreverse futures))
           (prog1
               (block collect
                 (loop for f in futures
                       collect (loop
                                 (when (%await f deadline)
                                   (when (eq :failed (future-state f))
                                     (%cancel-all futures))
                                   (return (values (%outcome f))))
                                 (multiple-value-bind (action arg)
                                     (%signal-timeout f seconds)
                                   (ecase action
                                     (:keep-waiting
                                      (setf seconds arg
                                            deadline (%deadline arg)))
                                     (:use-value (return arg))
                                     (:give-up
                                      (%cancel-all futures)
                                      (return-from collect nil)))))))
             (setf finished t)))
      (unless finished
        (%cancel-all futures)))))

(defun %wait-satisfied-p (return-when done pending)
  (or (null pending)
      (and (eq return-when :first-completed) done)
      (and (eq return-when :first-exception)
           (some (lambda (f) (eq :failed (future-state f))) done))))

(defun wait-all (futures &key timeout (return-when :all-completed))
  "Wait on FUTURES (concurrent.futures.wait). Return (VALUES done not-done),
two lists of distinct futures. RETURN-WHEN is :ALL-COMPLETED,
:FIRST-COMPLETED or :FIRST-EXCEPTION. TIMEOUT runs out: return what is done
so far, no condition."
  (check-type futures list)
  (check-type timeout (or null (real 0)))
  (check-type return-when (member :all-completed :first-completed :first-exception))
  (let ((futures (%dedup futures))
        (deadline (%deadline timeout))
        (waiter (%make-waiter)))
    (multiple-value-bind (done pending) (%waiter-install waiter futures)
      (unwind-protect
           (loop until (%wait-satisfied-p return-when done pending)
                 do (let ((new (%waiter-take waiter deadline)))
                      (unless new
                        (return))
                      (setf done (append done new)
                            pending (set-difference pending new :test #'eq))))
        (%waiter-uninstall waiter pending))
      (values done pending))))

(defun as-completed (function futures &key timeout)
  "Call FUNCTION on each of FUTURES as it finishes (done, failed or
cancelled), each future once (duplicates dropped). Order is completion
order and is not part of the contract. TIMEOUT (seconds, whole call) runs
out: signal FUTURE-TIMEOUT on the first unfinished future (KEEP-WAITING,
GIVE-UP returns NIL, USE-VALUE returns its value). Returns NIL."
  (check-type function function)
  (check-type futures list)
  (check-type timeout (or null (real 0)))
  (let ((futures (%dedup futures))
        (deadline (%deadline timeout))
        (seconds timeout)
        (waiter (%make-waiter)))
    (multiple-value-bind (done pending) (%waiter-install waiter futures)
      (unwind-protect
           (progn
             (mapc function done)
             (loop while pending
                   do (let ((new (%waiter-take waiter deadline)))
                        (if new
                            (progn
                              (setf pending (set-difference pending new :test #'eq))
                              (mapc function new))
                            (multiple-value-bind (action arg)
                                (%signal-timeout (first pending) seconds)
                              (ecase action
                                (:keep-waiting
                                 (setf seconds arg
                                       deadline (%deadline arg)))
                                ((:give-up :use-value)
                                 (return-from as-completed arg))))))))
        (%waiter-uninstall waiter pending))
      nil)))
