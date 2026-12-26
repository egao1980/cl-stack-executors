(in-package #:cl-stack-executors)

;;; Bounded worker count, unbounded FIFO queue. Per-instance: do not share one
;;; pool across event loops.
;;;
;;; Managed blocking (#4). Every thread is idle, blocked (in a blocking
;;; section) or busy. A queued task starts while fewer than WORKERS threads are
;;; busy; when no idle thread is there for it, a new one starts, up to
;;; MAX-WORKERS in all, blocked ones included. Threads beyond WORKERS leave
;;; after KEEP-ALIVE idle seconds. With MAX-WORKERS = WORKERS (the default) the
;;; pool is fixed: sections are counted and nothing else changes.

(defstruct (%pool (:constructor %make-pool (workers max-workers keep-alive name))
                  (:copier nil))
  "The state of a THREAD-POOL, under LOCK. A structure, because every task
reads most of it."
  (executor nil)
  (workers 1 :type fixnum :read-only t)
  (max-workers 1 :type fixnum :read-only t)
  (keep-alive 0 :type real :read-only t)
  (name nil :read-only t)
  (lock (cp:make-lock :name "thread-pool") :read-only t)
  (wakeups (cp:make-semaphore :name "thread-pool") :read-only t) ; idle threads wait here
  ;; FIFO of futures; TAIL is its last cons.
  (queue '() :type list)
  (tail '() :type list)
  (queued 0 :type fixnum)
  ;; Live threads; those that end after the shutdown stay, to be joined.
  (threads '() :type list)
  (size 0 :type fixnum)
  ;; Threads that look at the queue before they do anything else: waiting for
  ;; a task, or just started.
  (idle 0 :type fixnum)
  (blocked 0 :type fixnum)
  ;; Permits of WAKEUPS that no thread has accounted for yet. Too low is safe
  ;; (a thread looks at the queue once more than needed), too high is not.
  (waking 0 :type fixnum)
  (peak 0 :type fixnum)
  (started 0 :type fixnum)
  (running-p t))

(defclass thread-pool (executor)
  ((state :initarg :state :reader %pool-state)))

(defun thread-pool-p (x) (typep x 'thread-pool))

(defun thread-pool-workers (pool)
  "The most threads of POOL that run tasks side by side, blocked ones aside."
  (%pool-workers (%pool-state pool)))

(defun thread-pool-max-workers (pool)
  "The most threads POOL may have, blocked ones included."
  (%pool-max-workers (%pool-state pool)))

(defun thread-pool-keep-alive (pool)
  "Idle seconds after which a thread beyond THREAD-POOL-WORKERS leaves."
  (%pool-keep-alive (%pool-state pool)))

;;; Scheduling. The functions up to %POOL-WORKER run with the lock held.

(defun %pool-busy (pool)
  (- (%pool-size pool) (%pool-idle pool) (%pool-blocked pool)))

(defun %pool-start-worker (pool)
  "Start a thread, counted as idle, and record it for EXECUTOR-SHUTDOWN."
  (push (cp:make-thread (lambda () (%pool-worker pool))
                        :name (format nil "~A-~D" (%pool-name pool)
                                      (incf (%pool-started pool))))
        (%pool-threads pool))
  (incf (%pool-idle pool))
  (setf (%pool-peak pool) (max (%pool-peak pool) (incf (%pool-size pool)))))

(defun %pool-dispatch (pool)
  "Give the queued tasks that may start now a thread. Call after a task was
queued or a thread stopped being busy. → how many idle threads to wake with
%POOL-WAKE, once the lock is released: a thread woken under it would only
wait for it."
  (let* ((due (min (%pool-queued pool)
                   (- (%pool-workers pool) (%pool-busy pool))))
         (wake (max 0 (- (min due (%pool-idle pool)) (%pool-waking pool)))))
    (incf (%pool-waking pool) wake)
    (loop while (and (< (%pool-idle pool) due)
                     (< (%pool-size pool) (%pool-max-workers pool)))
          do (%pool-start-worker pool))
    wake))

(defun %pool-wake (pool count)
  (when (plusp count)
    (cp:signal-semaphore (%pool-wakeups pool) :count count)))

(defun %pool-all-blocked-p (pool)
  "True when a pool that may grow has all its threads in blocking sections."
  (and (= (%pool-blocked pool) (%pool-max-workers pool))
       (> (%pool-max-workers pool) (%pool-workers pool))))

(defun %pool-push (pool future)
  (let ((cell (list future)))
    (if (%pool-queue pool)
        (setf (cdr (%pool-tail pool)) cell)
        (setf (%pool-queue pool) cell))
    (setf (%pool-tail pool) cell)
    (incf (%pool-queued pool))))

(defun %pool-next (pool deadline)
  "What the calling thread, which counts as idle, does next: the future to
run, :LEAVE, or :WAIT until DEADLINE (NIL: no limit), the second value."
  (cond ((and (%pool-queue pool)
              (< (%pool-busy pool) (%pool-workers pool)))
         (decf (%pool-queued pool))
         (pop (%pool-queue pool)))
        ;; Shut down: the queue is empty, or enough busy threads drain it.
        ((not (%pool-running-p pool)) :leave)
        ((<= (%pool-size pool) (%pool-workers pool)) (values :wait nil))
        (t (let ((deadline (or deadline (%deadline (%pool-keep-alive pool)))))
             (if (zerop (%remaining deadline))
                 :leave
                 (values :wait deadline))))))

(defun %pool-forget (pool)
  "Take the calling thread off the count. After the shutdown it stays in the
list, so that EXECUTOR-SHUTDOWN joins it."
  (decf (%pool-size pool))
  (when (%pool-running-p pool)
    (setf (%pool-threads pool)
          (delete (cp:current-thread) (%pool-threads pool) :test #'eq))))

(defun %pool-worker (pool)
  "Run queued futures until %POOL-NEXT says to leave. Cancelled futures are
skipped by %FUTURE-RUN. An ABORT in a task ends that task only. Any other exit
that unwinds the thread (THROW past the worker, a destroyed thread) starts a
replacement when WORKERS or the queue need one."
  (let ((*worker-pool* pool)
        (phase :idle))                  ; how the pool counts this thread
    (flet ((take ()
             (let ((deadline nil) (woken nil))
               (loop
                 (let ((next (cp:with-lock ((%pool-lock pool))
                               (when (eq phase :busy)
                                 (incf (%pool-idle pool))
                                 (setf phase :idle))
                               (when (and woken (plusp (%pool-waking pool)))
                                 (decf (%pool-waking pool)))
                               (multiple-value-bind (next until) (%pool-next pool deadline)
                                 (setf deadline until)
                                 (unless (eq next :wait)
                                   (decf (%pool-idle pool))
                                   (setf phase :busy))
                                 (when (eq next :leave)
                                   (%pool-forget pool)
                                   (setf phase :gone))
                                 next))))
                   (case next
                     (:wait (setf woken (cp:wait-on-semaphore
                                         (%pool-wakeups pool)
                                         :timeout (%remaining deadline))))
                     (:leave (return nil))
                     (t (return next))))))))
      (unwind-protect
           (loop for future = (take)
                 while future
                 do (with-simple-restart (abort "Abandon this task; the worker goes on.")
                      (%future-run future)))
        (unless (eq phase :gone)
          (%pool-wake
           pool
           (cp:with-lock ((%pool-lock pool))
             (when (eq phase :idle)
               (decf (%pool-idle pool))
               ;; It may have used up a permit without accounting for it.
               (setf (%pool-waking pool) 0))
             (%pool-forget pool)
             (when (and (%pool-running-p pool)
                        (< (%pool-size pool) (%pool-workers pool)))
               (%pool-start-worker pool))
             (%pool-dispatch pool))))))))

(defun make-thread-pool (&key (workers 4) (max-workers workers) (keep-alive 60)
                           (name "thread-pool"))
  "A pool of WORKERS threads with an unbounded queue. MAX-WORKERS above
WORKERS lets the pool add threads while others are in a blocking section (see
CALL-BLOCKING), up to MAX-WORKERS in all, blocked ones included; threads
beyond WORKERS leave after KEEP-ALIVE idle seconds."
  (check-type workers (integer 1))
  (check-type max-workers (integer 1))
  (check-type keep-alive (real 0))
  (when (< max-workers workers)
    (error 'executor-error
           :message (format nil ":MAX-WORKERS ~D is less than :WORKERS ~D"
                            max-workers workers)))
  (let* ((state (%make-pool workers max-workers keep-alive name))
         (pool (make-instance 'thread-pool :state state)))
    (setf (%pool-executor state) pool)
    (cp:with-lock ((%pool-lock state))
      (loop repeat workers do (%pool-start-worker state)))
    pool))

;;; Blocking sections

(defun %signal-saturated (pool continue message)
  (cerror continue 'thread-pool-saturated
          :executor (%pool-executor pool) :message message))

(defun call-blocking (thunk)
  "Call THUNK, which waits for something, and return its values. In a pool
thread the pool counts the thread as blocked meanwhile, so a queued task may
start in another one: use it for a wait on work that needs the same pool.
Waits on futures do this themselves. Nested sections count once; outside a
pool thread this is FUNCALL.

THREAD-POOL-SATURATED is signalled, before THUNK is called, when the section
would leave a queued task without any thread to run it (restart CONTINUE)."
  (check-type thunk function)
  (let ((pool *worker-pool*))
    (if (null pool)
        (funcall thunk)
        (let ((*worker-pool* nil)
              (entered nil))
          (flet ((enter (force)
                   (let ((wake (cp:with-lock ((%pool-lock pool))
                                 (incf (%pool-blocked pool))
                                 (setf entered t)
                                 (prog1 (%pool-dispatch pool)
                                   (when (and (not force)
                                              (%pool-all-blocked-p pool)
                                              (notevery #'future-cancelled-p
                                                        (%pool-queue pool)))
                                     (decf (%pool-blocked pool))
                                     (setf entered nil))))))
                     (%pool-wake pool wake)
                     entered)))
            (unwind-protect
                 (progn
                   (unless (enter nil)
                     (%signal-saturated
                      pool "Wait anyway; the queued tasks wait for a section to end."
                      "blocking here leaves no thread for the queued tasks")
                     (enter t))
                   (funcall thunk))
              (when entered
                (cp:with-lock ((%pool-lock pool))
                  (decf (%pool-blocked pool))))))))))

(defmacro with-blocking-section (&body body)
  "Run BODY, a wait, as CALL-BLOCKING does."
  `(call-blocking (lambda () ,@body)))

(defun thread-pool-stats (pool)
  "(:THREADS n :IDLE n :BLOCKED n :QUEUED n :PEAK n) of POOL now. The threads
that are neither idle nor blocked run a task; PEAK is the most threads there
have been."
  (check-type pool thread-pool)
  (let ((pool (%pool-state pool)))
    (cp:with-lock ((%pool-lock pool))
      (list :threads (%pool-size pool)
            :idle (%pool-idle pool)
            :blocked (%pool-blocked pool)
            :queued (%pool-queued pool)
            :peak (%pool-peak pool)))))

;;; The executor protocol

(defmethod executor-running-p ((executor thread-pool))
  (%pool-running-p (%pool-state executor)))

(defmethod executor-length ((executor thread-pool))
  ;; Cancelled futures count until a worker pops and skips them.
  (let ((pool (%pool-state executor)))
    (cp:with-lock ((%pool-lock pool))
      (%pool-queued pool))))

(defmethod executor-submit ((executor thread-pool) thunk)
  "THREAD-POOL-SATURATED when every thread the pool may have is in a blocking
section; its CONTINUE restart queues the task until a section ends."
  (check-type thunk function)
  (let ((pool (%pool-state executor))
        (future (make-instance 'future :thunk thunk))
        (force nil))
    (loop
      ;; Decide under the pool lock, signal after it is released.
      (let ((result (cp:with-lock ((%pool-lock pool))
                      (cond ((not (%pool-running-p pool)) :shut-down)
                            ((and (not force) (%pool-all-blocked-p pool)) :saturated)
                            (t (%pool-push pool future)
                               (%pool-dispatch pool))))))
        (case result
          (:shut-down (error 'executor-shutdown-error
                             :executor executor
                             :message "thread pool is shut down"))
          (:saturated (%signal-saturated
                       pool "Queue the task; it waits for a section to end."
                       "every thread is blocked, none is left for the task")
                      (setf force t))
          (t (%pool-wake pool result)
             (return future)))))))

(defun %join-worker (thread)
  "Wait until THREAD has ended, also when it was destroyed."
  (handler-case (cp:join-thread thread)
    (cp:thread-failed () nil)))

(defmethod executor-shutdown ((executor thread-pool) &key (wait t) cancel-futures)
  "Idempotent. Queued futures still run (drain) unless CANCEL-FUTURES. The
threads stay listed, so a later call with WAIT T still joins. The drain can
start threads for tasks that block, so the list is read again after each join."
  (let ((pool (%pool-state executor))
        (dropped '())
        (joined (list (cp:current-thread))))
    (cp:with-lock ((%pool-lock pool))
      (setf (%pool-running-p pool) nil)
      (when cancel-futures
        (setf dropped (shiftf (%pool-queue pool) '())
              (%pool-queued pool) 0))
      (cp:signal-semaphore (%pool-wakeups pool) :count (1+ (%pool-idle pool))))
    ;; Outside the pool lock: cancel runs done callbacks.
    (mapc #'future-cancel dropped)
    (when wait
      (loop for thread = (cp:with-lock ((%pool-lock pool))
                           (find-if-not (lambda (thread) (member thread joined))
                                        (%pool-threads pool)))
            while thread
            do (%join-worker thread)
               (push thread joined))))
  executor)
