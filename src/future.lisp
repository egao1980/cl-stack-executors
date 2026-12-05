(in-package #:cl-stack-executors)

;;; Futures — concurrent.futures.Future. Contract stubs (cl-stack-executors#2).
;;; States: :pending → :running → :done | :failed; :pending → :cancelled.

(defclass future ()
  ((lock :initform (bt:make-lock "future") :reader %future-lock)
   (cvar :initform (bt:make-condition-variable :name "future")
         :reader %future-cvar)
   (state :initform :pending :accessor %future-state)
   (values :initform nil :accessor %future-values)
   (condition :initform nil :accessor %future-condition)
   (callbacks :initform nil :accessor %future-callbacks))
  (:documentation "Result of one task submitted with EXECUTOR-SUBMIT."))

(defun future-p (x) (typep x 'future))

(defun %not-implemented (name)
  (error "~S is not implemented yet (cl-stack-executors#2)" name))

(defun future-value (future &key timeout)
  "Wait for FUTURE and return the task's values.
A failed task: re-signal its condition (the same object) with ERROR, inside a
USE-VALUE restart. A cancelled future: signal FUTURE-CANCELLED (USE-VALUE).
TIMEOUT (seconds, NIL = no limit) runs out: signal FUTURE-TIMEOUT with
restarts KEEP-WAITING (&optional seconds), GIVE-UP (return NIL), USE-VALUE."
  (check-type future future)
  (check-type timeout (or null (real 0)))
  (%not-implemented 'future-value))

(defun future-condition (future &key timeout)
  "Wait for FUTURE; return the condition its task failed with, or NIL.
A cancelled future signals FUTURE-CANCELLED. TIMEOUT as in FUTURE-VALUE."
  (check-type future future)
  (check-type timeout (or null (real 0)))
  (%not-implemented 'future-condition))

(defun future-state (future)
  "One of :PENDING :RUNNING :DONE :FAILED :CANCELLED."
  (check-type future future)
  (%not-implemented 'future-state))

(defun future-done-p (future)
  "True when FUTURE is :DONE, :FAILED or :CANCELLED."
  (check-type future future)
  (%not-implemented 'future-done-p))

(defun future-cancelled-p (future)
  "True when FUTURE was cancelled."
  (check-type future future)
  (%not-implemented 'future-cancelled-p))

(defun future-cancel (future)
  "Cancel FUTURE if it has not started. Return T when it is now cancelled
(also when it already was). A running or finished task is left alone and
NIL is returned: running tasks are never interrupted and finish normally."
  (check-type future future)
  (%not-implemented 'future-cancel))

(defun future-add-done-callback (future function)
  "Call FUNCTION with FUTURE once it is done, failed or cancelled: on the
thread that finishes it, or right away when it already is. An error in
FUNCTION is WARNed and ignored. Returns FUTURE."
  (check-type future future)
  (check-type function function)
  (%not-implemented 'future-add-done-callback))

(defun pmap (executor function list &key timeout)
  "Submit (FUNCALL FUNCTION x) for each x of LIST on EXECUTOR; return the
results in LIST order (executor.map). The first failure in LIST order cancels
the futures that have not started, then re-signals as FUTURE-VALUE does.
TIMEOUT (seconds) is for the whole call: FUTURE-TIMEOUT."
  (check-type executor executor)
  (check-type function function)
  (check-type list list)
  (check-type timeout (or null (real 0)))
  (%not-implemented 'pmap))

(defun wait-all (futures &key timeout (return-when :all-completed))
  "Wait on FUTURES (concurrent.futures.wait). Return (VALUES done not-done),
two lists of distinct futures. RETURN-WHEN is :ALL-COMPLETED,
:FIRST-COMPLETED or :FIRST-EXCEPTION. TIMEOUT runs out: return what is done
so far, no condition."
  (check-type futures list)
  (check-type timeout (or null (real 0)))
  (check-type return-when (member :all-completed :first-completed :first-exception))
  (%not-implemented 'wait-all))

(defun as-completed (function futures &key timeout)
  "Call FUNCTION on each of FUTURES as it finishes (done, failed or
cancelled), each future once (duplicates dropped). Order is completion
order and is not part of the contract. TIMEOUT (seconds, whole call) runs
out: signal FUTURE-TIMEOUT (KEEP-WAITING, GIVE-UP returns NIL). Returns NIL."
  (check-type function function)
  (check-type futures list)
  (check-type timeout (or null (real 0)))
  (%not-implemented 'as-completed))
