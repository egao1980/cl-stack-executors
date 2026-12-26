(in-package #:cl-stack-executors)

;;; Bounded worker count, unbounded FIFO queue. Per-instance — not process-global.

(defclass thread-pool (executor)
  ((lock :initform (cp:make-lock :name "thread-pool") :reader %pool-lock)
   (cvar :initform (cp:make-condition-variable :name "thread-pool")
         :reader %pool-cvar)
   (queue :initform nil :accessor %pool-queue)
   (threads :initform nil :accessor %pool-threads)
   (running :initform t :accessor %pool-running-p)
   (workers :initarg :workers :reader thread-pool-workers)
   (name :initarg :name :reader %pool-name)))

(defun thread-pool-p (x) (typep x 'thread-pool))

(defun %pool-start-worker (pool index)
  "Start worker INDEX and record it. Call with the pool lock held, so
EXECUTOR-SHUTDOWN sees every thread it has to join."
  (let ((thread (cp:make-thread (lambda () (%pool-worker pool index))
                                :name (format nil "~A-~D" (%pool-name pool) index))))
    (push thread (%pool-threads pool))
    thread))

(defun make-thread-pool (&key (workers 4) (name "thread-pool"))
  (check-type workers (integer 1))
  (let ((pool (make-instance 'thread-pool :workers workers :name name)))
    (cp:with-lock ((%pool-lock pool))
      (loop for i from 1 to workers
            do (%pool-start-worker pool i)))
    pool))

(defun %pool-worker (pool index)
  "Run queued futures. Exits once the pool is shut down and the queue is
empty (shutdown drains). Cancelled futures are skipped by %FUTURE-RUN. An
ABORT in a task ends that task only. Any other exit that unwinds the thread
(THROW past the worker, a destroyed thread) starts a replacement while the
pool is running, so queued work still runs."
  (let ((normal-exit nil))
    (unwind-protect
         (loop
           (let ((future (cp:with-lock ((%pool-lock pool))
                           (loop
                             (let ((q (%pool-queue pool)))
                               (when q
                                 (setf (%pool-queue pool) (cdr q))
                                 (return (car q))))
                             (unless (%pool-running-p pool)
                               (setf normal-exit t)
                               (return-from %pool-worker nil))
                             (cp:condition-wait (%pool-cvar pool)
                                                (%pool-lock pool))))))
             (with-simple-restart (abort "Abandon this task; the worker goes on.")
               (%future-run future))))
      (unless normal-exit
        (cp:with-lock ((%pool-lock pool))
          (when (%pool-running-p pool)
            (%pool-start-worker pool index)))))))

(defmethod executor-running-p ((executor thread-pool))
  (%pool-running-p executor))

(defmethod executor-length ((executor thread-pool))
  ;; Cancelled futures count until a worker pops and skips them.
  (cp:with-lock ((%pool-lock executor))
    (length (%pool-queue executor))))

(defmethod executor-submit ((executor thread-pool) thunk)
  (check-type thunk function)
  (let ((future (make-instance 'future :thunk thunk)))
    ;; Decide under the pool lock, signal after it is released.
    (unless (cp:with-lock ((%pool-lock executor))
              (when (%pool-running-p executor)
                (setf (%pool-queue executor)
                      (nconc (%pool-queue executor) (list future)))
                (cp:condition-notify (%pool-cvar executor))
                t))
      (error 'executor-shutdown-error
             :executor executor
             :message "thread pool is shut down"))
    future))

(defun %join-worker (thread)
  "Wait until THREAD has ended, also when it was destroyed."
  (handler-case (cp:join-thread thread)
    (cp:thread-failed () nil)))

(defmethod executor-shutdown ((executor thread-pool) &key (wait t) cancel-futures)
  "Idempotent. Queued futures still run (drain) unless CANCEL-FUTURES. The
thread list is kept, so a later call with WAIT T still joins. No worker
starts after the pool stops running, so the list read here is complete."
  (let ((dropped '())
        (threads '()))
    (cp:with-lock ((%pool-lock executor))
      (setf (%pool-running-p executor) nil
            threads (%pool-threads executor))
      (when cancel-futures
        (setf dropped (%pool-queue executor)
              (%pool-queue executor) nil))
      (cp:condition-broadcast (%pool-cvar executor)))
    ;; Outside the pool lock: cancel runs done callbacks.
    (mapc #'future-cancel dropped)
    (when wait
      (dolist (thread threads)
        (unless (eq thread (cp:current-thread))
          (%join-worker thread)))))
  executor)
