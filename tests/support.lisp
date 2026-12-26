(in-package #:cl-stack-executors/tests)

;;; Latches for deterministic sync, and pools that never hang a failed test.

(defconstant +guard+ 10
  "Seconds. Hang guard only: a correct run never gets near it.")

(defstruct (latch (:constructor %make-latch))
  (lock (cp:make-lock :name "latch"))
  (cvar (cp:make-condition-variable :name "latch"))
  (openp nil))

(defvar *latches* nil
  "Latches made inside WITH-POOL; opened before the pool is joined.")

(defun make-latch ()
  (let ((l (%make-latch)))
    (push l *latches*)
    l))

(defun latch-open (latch)
  (cp:with-lock ((latch-lock latch))
    (setf (latch-openp latch) t)
    (cp:condition-broadcast (latch-cvar latch)))
  latch)

(defun latch-wait (latch)
  "Block until LATCH is open. NIL if +GUARD+ seconds pass first."
  (let ((deadline (+ (get-internal-real-time)
                     (* +guard+ internal-time-units-per-second))))
    (cp:with-lock ((latch-lock latch))
      (loop
        (when (latch-openp latch) (return t))
        (when (>= (get-internal-real-time) deadline) (return nil))
        (cp:condition-wait (latch-cvar latch) (latch-lock latch) :timeout 0.5)))))

(defun open-all-latches ()
  (dolist (l *latches*)
    (ignore-errors (latch-open l))))

(defmacro with-pool ((var &rest options) &body body)
  "Run BODY with a fresh thread pool (one worker unless OPTIONS, those of
   MAKE-THREAD-POOL, say otherwise). Cleanup opens every latch made in BODY,
   drops what is still queued (so blocked tasks end) and joins the pool."
  `(let ((*latches* nil)
         (,var (make-thread-pool ,@options :workers 1 :name "futures-test")))
     (unwind-protect (progn ,@body)
       (open-all-latches)
       (ignore-errors (executor-shutdown ,var :wait t :cancel-futures t)))))

(defun eventually (test)
  "Call TEST until it returns true. → that value; NIL once +GUARD+ seconds
   have passed."
  (loop with deadline = (+ (get-internal-real-time)
                           (* +guard+ internal-time-units-per-second))
        for value = (funcall test)
        until (or value (>= (get-internal-real-time) deadline))
        do (sleep 0.001)
        finally (return value)))

(defun stat (pool key)
  (getf (thread-pool-stats pool) key))

(defun value (future)
  "FUTURE-VALUE with the hang guard."
  (future-value future :timeout +guard+))

(defun blocker (latch &optional value (started nil))
  "Thunk: open STARTED (if any), wait for LATCH, return VALUE."
  (lambda ()
    (when started (latch-open started))
    (latch-wait latch)
    value))

(define-condition boom (error)
  ((tag :initarg :tag :reader boom-tag :initform nil))
  (:report (lambda (c s) (format s "boom ~S" (boom-tag c)))))

(defmacro with-collector ((push-fn get-fn) &body body)
  "Thread-safe list: (PUSH-FN x), (GET-FN) → list."
  (let ((lock (gensym "LOCK")) (items (gensym "ITEMS")))
    `(let ((,lock (cp:make-lock :name "collector")) (,items nil))
       (flet ((,push-fn (x) (cp:with-lock (,lock) (push x ,items)) x)
              (,get-fn () (cp:with-lock (,lock) (copy-list ,items))))
         ,@body))))

(defun set= (a b)
  (and (subsetp a b :test #'equal) (subsetp b a :test #'equal)))

;;; Gold data from tests/parity/gen_futures_gold.py.

(defparameter *gold*
  (with-open-file (in (asdf:system-relative-pathname
                       "cl-stack-executors" "tests/parity/futures-gold.sexp"))
    (with-standard-io-syntax
      (let ((*read-eval* nil)
            (*package* (find-package '#:cl-stack-executors/tests)))
        (read in)))))

(defun gold (scenario key)
  (let ((entry (assoc scenario *gold*)))
    (assert entry () "no gold scenario ~S" scenario)
    (getf (cdr entry) key)))
