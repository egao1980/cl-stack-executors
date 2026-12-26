(in-package #:cl-stack-executors/tests)

;;; Workers blocked on nested work (cl-stack-executors#4). Every wait is on a
;;; state the pool reports (EVENTUALLY) or on a latch, never on a sleep that
;;; has to be long enough.

(defun nest (pool depth)
  "A task on POOL that waits for a task on POOL, DEPTH deep. → its future,
   whose value is DEPTH."
  (executor-submit pool (lambda ()
                          (if (= depth 1)
                              1
                              (1+ (future-value (nest pool (1- depth))))))))

(defun in-section (latch &key (started nil))
  "Thunk: a blocking section that opens STARTED and waits for LATCH."
  (lambda ()
    (with-blocking-section
      (when started (latch-open started))
      (latch-wait latch))))

(defun quiet-p (pool)
  "True once no task runs or waits in POOL and every section has ended."
  (destructuring-bind (&key threads idle blocked queued &allow-other-keys)
      (thread-pool-stats pool)
    (and (= threads idle) (zerop blocked) (zerop queued))))

;;; Nesting

(deftest nesting-deeper-than-the-pool-finishes
  (with-pool (ex :workers 2 :max-workers 16)
    (ok (eql 12 (value (nest ex 12))))
    (ok (eventually (lambda () (quiet-p ex))))
    (ok (= 12 (stat ex :peak)) "one thread for each level, no more")))

(deftest without-compensation-the-same-nesting-blocks
  (with-pool (ex :workers 2)
    (let ((f (nest ex 4)))
      ;; Both threads wait for the queued task, which only they could run.
      (ok (eventually (lambda () (and (= 2 (stat ex :blocked))
                                      (= 1 (stat ex :queued))))))
      (ok (= 2 (stat ex :threads)))
      (ok (not (future-done-p f)))
      (executor-shutdown ex :wait t :cancel-futures t)
      (ok (eq :failed (future-state f)) "dropping the queued task ends the wait"))))

(deftest nesting-through-the-multi-future-waits
  (with-pool (ex :max-workers 8)
    (flet ((square (x) (* x x)))
      (ok (equal '(1 4 9)
                 (value (executor-submit ex (lambda () (pmap ex #'square '(1 2 3)))))))
      (ok (= 2 (value (executor-submit
                       ex (lambda ()
                            (length (wait-all (list (executor-submit ex (lambda () 1))
                                                    (executor-submit ex (lambda () 2))))))))))
      (ok (= 3 (value (executor-submit
                       ex (lambda ()
                            (let ((sum 0))
                              (as-completed (lambda (f) (incf sum (future-value f)))
                                            (list (executor-submit ex (lambda () 1))
                                                  (executor-submit ex (lambda () 2))))
                              sum)))))))))

(deftest explicit-section-lets-a-queued-task-run
  (with-pool (ex :max-workers 2)
    (let* ((latch (make-latch))
           (f (executor-submit ex (in-section latch))))
      (value (executor-submit ex (lambda () (latch-open latch))))
      (ok (value f))
      (ok (= 2 (stat ex :peak))))))

(deftest no-extra-thread-without-queued-work
  (with-pool (ex :max-workers 4)
    (let ((latch (make-latch)) (started (make-latch)))
      (executor-submit ex (in-section latch :started started))
      (ok (latch-wait started))
      (ok (= 1 (stat ex :threads))))))

(deftest tasks-that-do-not-block-never-add-a-thread
  (with-pool (ex :workers 2 :max-workers 8)
    (let* ((latch (make-latch))
           (fs (loop repeat 6 collect (executor-submit ex (blocker latch 1)))))
      (ok (eventually (lambda () (= 4 (stat ex :queued)))))
      (ok (= 2 (stat ex :threads)))
      (latch-open latch)
      (ok (= 6 (reduce #'+ (mapcar #'value fs)))))))

(deftest a-thread-back-from-a-section-does-not-raise-the-limit
  (with-pool (ex :max-workers 2)
    (let* ((section (make-latch)) (first (make-latch)) (second (make-latch))
           (back (make-latch)) (second-running (make-latch)))
      (executor-submit ex (lambda ()
                            (funcall (in-section section))
                            (latch-open back)
                            (latch-wait first)))
      (executor-submit ex (blocker second nil second-running))
      (ok (latch-wait second-running))
      (let ((third (executor-submit ex (lambda () 3))))
        (latch-open section)
        (ok (latch-wait back))
        ;; Two threads run now, one more than :WORKERS. The one that ends first
        ;; must leave the queued task alone while the other still runs.
        (latch-open second)
        (ok (eventually (lambda () (= 1 (stat ex :idle)))))
        (ok (= 1 (stat ex :queued)))
        (latch-open first)
        (ok (eql 3 (value third)))))))

;;; The cap

(deftest nesting-deeper-than-the-cap-fails-instead-of-hanging
  (with-pool (ex :max-workers 3)
    (let ((condition (future-condition (nest ex 10) :timeout +guard+)))
      (ok (typep condition 'thread-pool-saturated))
      (ok (eq ex (executor-error-executor condition))))
    (ok (eventually (lambda () (quiet-p ex))))
    (ok (= 3 (stat ex :peak)) "blocked threads count towards the cap")
    (ok (eql 3 (value (nest ex 3))) "the pool still works")))

(deftest continue-waits-at-the-cap
  (with-pool (ex :max-workers 2)
    (let* ((latch (make-latch)) (started (make-latch)) (signalled (make-latch))
           (a (executor-submit ex (in-section latch :started started))))
      (ok (latch-wait started))
      (let* ((go (make-latch)) (running (make-latch))
             (b (executor-submit
                 ex (lambda ()
                      (latch-open running)
                      (latch-wait go)
                      (handler-bind ((thread-pool-saturated
                                       (lambda (c) (latch-open signalled) (continue c))))
                        (funcall (in-section latch)))))))
        (ok (latch-wait running))
        (let ((c (executor-submit ex (lambda () :late))))
          (latch-open go)
          (ok (latch-wait signalled))
          (ok (eventually (lambda () (= 2 (stat ex :blocked)))))
          (ok (eq :pending (future-state c)))
          (ok (= 2 (stat ex :threads)))
          (latch-open latch)
          (ok (value a))
          (ok (value b))
          (ok (eq :late (value c)) "runs once a section has ended"))))))

(deftest submit-signals-when-every-thread-is-blocked-at-the-cap
  (with-pool (ex :max-workers 2)
    (let ((latch (make-latch)))
      (loop for blocked from 1 to 2
            do (executor-submit ex (in-section latch))
               (ok (eventually (lambda () (= blocked (stat ex :blocked))))))
      (ok (signals (executor-submit ex (lambda ())) 'thread-pool-saturated))
      (ok (zerop (stat ex :queued)) "the refused task is not queued")
      (let ((f (handler-bind ((thread-pool-saturated #'continue))
                 (executor-submit ex (lambda () :queued)))))
        (ok (= 1 (stat ex :queued)))
        (latch-open latch)
        (ok (eq :queued (value f)))))))

(deftest a-cancelled-task-does-not-saturate-the-pool
  (with-pool (ex :max-workers 2)
    (let ((latch (make-latch)) (go (make-latch)) (started (make-latch)))
      (executor-submit ex (in-section latch))
      (ok (eventually (lambda () (= 1 (stat ex :blocked)))))
      (let ((f (executor-submit ex (lambda ()
                                     (latch-open started)
                                     (latch-wait go)
                                     (funcall (in-section latch))
                                     :fine))))
        (ok (latch-wait started))
        (future-cancel (executor-submit ex (lambda ())))
        (latch-open go)
        (ok (eventually (lambda () (= 2 (stat ex :blocked)))))
        (latch-open latch)
        (ok (eq :fine (value f)))))))

;;; Extra threads leave

(deftest extra-threads-leave-after-keep-alive
  (with-pool (ex :workers 2 :max-workers 8 :keep-alive 0.02)
    (value (nest ex 8))
    (ok (= 8 (stat ex :peak)))
    (ok (eventually (lambda () (= 2 (stat ex :threads)))))
    (ok (eql 8 (value (nest ex 8))) "and come back when they are needed")))

(deftest extra-threads-are-reused-within-keep-alive
  (with-pool (ex :max-workers 8 :keep-alive 3600)
    (value (nest ex 5))
    (ok (eventually (lambda () (quiet-p ex))))
    (value (nest ex 5))
    (ok (= 5 (stat ex :threads) (stat ex :peak)))))

;;; Counts

(deftest-parametrize leaving-a-section-restores-the-counts
    ((exit)
     :ids ("return" "error" "throw" "abort" "nested-error")
     ((lambda () (call-blocking (lambda () 1))))
     ((lambda () (call-blocking (lambda () (error 'boom)))))
     ((lambda () (catch 'out (call-blocking (lambda () (throw 'out nil))))))
     ((lambda () (call-blocking #'abort)))
     ((lambda () (with-blocking-section (with-blocking-section (error 'boom))))))
  (with-pool (ex :max-workers 2)
    (future-condition (executor-submit ex exit) :timeout +guard+)
    (ok (eventually (lambda () (quiet-p ex))))
    (ok (= 1 (stat ex :threads)))
    (ok (eql 5 (value (executor-submit ex (lambda () 5)))))))

(deftest a-killed-thread-leaves-its-section
  (with-pool (ex :max-workers 2)
    (let ((worker nil) (latch (make-latch)) (started (make-latch)))
      (executor-submit ex (lambda ()
                            (setf worker (cp:current-thread))
                            (funcall (in-section latch :started started))))
      (ok (latch-wait started))
      (cp:destroy-thread worker)
      (ok (eventually (lambda () (quiet-p ex))))
      (ok (= 1 (stat ex :threads)) "replaced")
      (ok (eql 5 (value (executor-submit ex (lambda () 5))))))))

(deftest nested-sections-count-once
  (with-pool (ex :max-workers 4)
    (let ((latch (make-latch)) (started (make-latch)))
      (executor-submit ex (lambda ()
                            (with-blocking-section
                              (funcall (in-section latch :started started)))))
      (ok (latch-wait started))
      (ok (= 1 (stat ex :blocked))))))

(deftest call-blocking-outside-a-pool-just-calls
  (ok (equal '(1 2) (multiple-value-list (call-blocking (lambda () (values 1 2))))))
  (ok (equal '(1 2) (multiple-value-list (with-blocking-section (values 1 2)))))
  (ok (signals (call-blocking (lambda () (error 'boom))) 'boom)))

(deftest call-blocking-returns-all-values-in-a-pool
  (with-pool (ex :max-workers 2)
    (ok (equal '(1 2)
               (value (executor-submit
                       ex (lambda ()
                            (multiple-value-list
                             (call-blocking (lambda () (values 1 2)))))))))))

;;; Options

(deftest the-default-pool-is-fixed
  (with-pool (ex :workers 3)
    (ok (= 3 (thread-pool-workers ex) (thread-pool-max-workers ex)))
    (ok (= 3 (stat ex :threads) (stat ex :peak)))))

(deftest max-workers-below-workers-is-an-error
  (ok (signals (make-thread-pool :workers 3 :max-workers 2) 'executor-error))
  (ok (signals (make-thread-pool :keep-alive -1) 'type-error)))

;;; Shutdown

(deftest shutdown-drains-nested-work-of-blocked-threads
  (with-pool (ex :max-workers 2)
    (let* ((go (make-latch)) (submitted (make-latch))
           (f (executor-submit
               ex (lambda ()
                    (let ((child (executor-submit ex (lambda () 7))))
                      (latch-open submitted)
                      (latch-wait go)
                      (future-value child))))))
      (ok (latch-wait submitted))
      (executor-shutdown ex :wait nil)
      (latch-open go)
      ;; The wait starts a thread for CHILD although the pool is shut down,
      ;; and this call joins that thread too.
      (executor-shutdown ex :wait t)
      (ok (eq :done (future-state f)))
      (ok (eql 7 (value f)))
      (ok (zerop (stat ex :threads))))))

(deftest shutdown-while-threads-are-blocked
  (with-pool (ex :workers 2 :max-workers 4)
    (let* ((latch (make-latch))
           (fs (loop repeat 3 collect (executor-submit ex (in-section latch)))))
      (ok (eventually (lambda () (= 3 (stat ex :blocked)))))
      (executor-shutdown ex :wait nil :cancel-futures t)
      (ok (signals (executor-submit ex (lambda ())) 'executor-shutdown-error))
      (latch-open latch)
      (executor-shutdown ex :wait t)
      (ok (every (lambda (f) (eq :done (future-state f))) fs))
      (ok (zerop (stat ex :threads))))))

;;; Stress

(deftest many-short-tasks-some-nested
  (with-pool (ex :workers 4 :max-workers 64 :keep-alive 0.005)
    (let ((total 0))
      (dotimes (round 20)
        (incf total (reduce #'+ (mapcar #'value
                                        (loop for i below 500
                                              collect (if (zerop (mod i 25))
                                                          (nest ex 3)
                                                          (executor-submit ex (lambda () 1))))))))
      (ok (= total (* 20 (+ (* 20 3) 480)))))
    (ok (eventually (lambda () (quiet-p ex))))
    (ok (<= (stat ex :peak) 64))
    (ok (eventually (lambda () (= 4 (stat ex :threads)))))))
