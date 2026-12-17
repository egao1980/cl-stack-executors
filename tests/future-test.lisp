(in-package #:cl-stack-executors/tests)

;;; Tasks that leave without an ERROR (cl-stack-executors#5).

(define-condition stop-now (serious-condition) ()
  (:report "stop now"))

(deftest abort-in-task-keeps-the-worker
  (with-pool (ex)
    (let* ((f1 (executor-submit ex (lambda () (abort))))
           (f2 (executor-submit ex (lambda () 42))))
      (ok (eql 42 (value f2)) "the next task runs")
      (ok (eq :failed (future-state f1)))
      (ok (typep (future-condition f1) 'executor-error)))))

(deftest serious-condition-in-task-is-stored
  (with-pool (ex)
    (let* ((f1 (executor-submit ex (lambda () (error 'stop-now))))
           (f2 (executor-submit ex (lambda () 43))))
      (ok (eql 43 (value f2)) "the next task runs")
      (ok (eq :failed (future-state f1)))
      (ok (typep (future-condition f1) 'stop-now))
      (ok (signals (value f1) 'stop-now)
          "FUTURE-VALUE re-signals it"))))

(deftest killed-worker-is-replaced
  (with-pool (ex)
    (let* ((started (make-latch))
           (never (make-latch))
           (worker nil)
           (f1 (executor-submit ex (lambda ()
                                     (setf worker (bt:current-thread))
                                     (latch-open started)
                                     (latch-wait never)))))
      (ok (latch-wait started))
      (bt:destroy-thread worker)
      (let ((f2 (executor-submit ex (lambda () 44))))
        (ok (eql 44 (value f2)) "a worker still serves the pool")
        (ok (eq :failed (future-state f1)))))))

(deftest aborting-callback-keeps-worker-and-other-callbacks
  (with-pool (ex)
    (let* ((gate (make-latch))
           (ran nil)
           (f1 (executor-submit ex (blocker gate :one))))
      (future-add-done-callback f1 (lambda (f) (declare (ignore f)) (abort)))
      (future-add-done-callback f1 (lambda (f) (declare (ignore f)) (setf ran t)))
      (latch-open gate)
      (let ((f2 (executor-submit ex (lambda () 45))))
        (ok (eql 45 (value f2)))
        (ok (eq :one (value f1)))
        (ok ran "the second callback ran")))))

;;; Futures: Lisp-side contract (restarts, values, inline, callbacks).

(deftest inline-submit-returns-done-future
  (let* ((ex (make-inline-executor))
         (f (executor-submit ex (lambda () (values 1 2)))))
    (ok (future-p f))
    (ok (future-done-p f))
    (ok (eq :done (future-state f)))
    (ok (equal '(1 2) (multiple-value-list (future-value f))))))

(deftest inline-stores-error-in-future
  (let* ((ex (make-inline-executor))
         (err (make-condition 'boom :tag :inline))
         (f nil))
    (ok (null (nth-value 1 (ignore-errors
                            (setf f (executor-submit ex (lambda () (error err))))
                            t)))
        "the error does not escape executor-submit")
    (ok (eq :failed (future-state f)))
    (ok (eq err (future-condition f)))
    (ok (eq err (handler-case (future-value f) (boom (e) e))))))

(deftest pool-future-multiple-values
  (with-pool (ex)
    (let ((f (executor-submit ex (lambda () (values :a :b :c)))))
      (ok (equal '(:a :b :c) (multiple-value-list (value f)))))))

(deftest failed-future-use-value-restart
  (with-pool (ex)
    (let ((f (executor-submit ex (lambda () (error 'boom)))))
      (ok (eq :fallback
              (handler-bind ((boom (lambda (c)
                                     (declare (ignore c))
                                     (invoke-restart 'use-value :fallback))))
                (value f)))))))

(deftest warnings-in-task-are-not-stored
  (let* ((ex (make-inline-executor))
         (f (handler-bind ((warning #'muffle-warning))
              (executor-submit ex (lambda () (warn "just a warning") :fine)))))
    (ok (eq :done (future-state f)))
    (ok (eq :fine (future-value f)))))

(deftest timeout-condition-slots
  (with-pool (ex)
    (let* ((release (make-latch))
           (f (executor-submit ex (blocker release :late)))
           (c (handler-case (future-value f :timeout 0.05)
                (future-timeout (c) c))))
      (ok (typep c 'future-timeout))
      (ok (typep c 'executor-error))
      (ok (eq f (future-timeout-future c)))
      (ok (eql 0.05 (future-timeout-seconds c)))
      (ok (not (future-done-p f))))))

(deftest timeout-keep-waiting-restart
  (with-pool (ex)
    (let* ((release (make-latch))
           (f (executor-submit ex (blocker release :late))))
      (ok (eq :late
              (handler-bind ((future-timeout
                               (lambda (c)
                                 (declare (ignore c))
                                 (latch-open release)
                                 (invoke-restart 'keep-waiting +guard+))))
                (future-value f :timeout 0.05)))))))

(deftest timeout-give-up-restart
  (with-pool (ex)
    (let* ((release (make-latch))
           (f (executor-submit ex (blocker release :late))))
      (ok (null (handler-bind ((future-timeout
                                 (lambda (c)
                                   (declare (ignore c))
                                   (invoke-restart 'give-up))))
                  (future-value f :timeout 0.05))))
      (ok (not (future-done-p f)) "give-up leaves the future alone"))))

(deftest cancelled-condition-and-use-value
  (with-pool (ex :workers 1)
    (let* ((started (make-latch))
           (release (make-latch))
           (running (executor-submit ex (blocker release nil started))))
      (declare (ignorable running))
      (latch-wait started)
      (let ((f (executor-submit ex (lambda () :never))))
        (ok (future-cancel f))
        (ok (future-cancel f) "cancel again: still T")
        (let ((c (handler-case (future-value f) (future-cancelled (c) c))))
          (ok (typep c 'future-cancelled))
          (ok (eq f (future-cancelled-future c))))
        (ok (eq :instead
                (handler-bind ((future-cancelled
                                 (lambda (c)
                                   (declare (ignore c))
                                   (invoke-restart 'use-value :instead))))
                  (future-value f))))))))

(deftest done-callback-error-warns
  (let ((f (executor-submit (make-inline-executor) (lambda () 1)))
        (later nil))
    (ok (signals (future-add-done-callback f (lambda (fut)
                                               (declare (ignore fut))
                                               (error "bad callback")))
                 'warning))
    (handler-bind ((warning #'muffle-warning))
      (future-add-done-callback f (lambda (fut)
                                    (declare (ignore fut))
                                    (error "bad callback"))))
    (future-add-done-callback f (lambda (fut) (setf later (future-value fut))))
    (ok (eql 1 later))))

(deftest pool-error-is-not-warned
  (with-pool (ex)
    (let* ((warned nil)
           (f (handler-bind ((warning (lambda (w)
                                        (setf warned w)
                                        (muffle-warning w))))
                (let ((f (executor-submit ex (lambda () (error 'boom)))))
                  (wait-all (list f) :timeout +guard+)
                  f))))
      (ok (eq :failed (future-state f)))
      (ok (null warned)))))

(deftest pmap-empty-and-inline
  (ok (null (pmap (make-inline-executor) #'1+ '())))
  (ok (equal '(2 3 4) (pmap (make-inline-executor) #'1+ '(1 2 3)))))

(deftest pmap-timeout
  (with-pool (ex :workers 1)
    (let ((release (make-latch)))
      (ok (signals (pmap ex (lambda (x) (latch-wait release) x) '(1 2)
                         :timeout 0.05)
                   'future-timeout)))))

(deftest wait-all-dedups-and-empty
  (multiple-value-bind (done not-done) (wait-all '())
    (ok (null done))
    (ok (null not-done)))
  (let ((f (executor-submit (make-inline-executor) (lambda () 1))))
    (multiple-value-bind (done not-done) (wait-all (list f f))
      (ok (equal (list f) done))
      (ok (null not-done)))))

(deftest as-completed-includes-cancelled
  (with-pool (ex :workers 1)
    (let* ((started (make-latch))
           (release (make-latch))
           (running (executor-submit ex (blocker release :r started))))
      (latch-wait started)
      (let ((queued (executor-submit ex (lambda () :q)))
            (seen nil))
        (future-cancel queued)
        (latch-open release)
        (as-completed (lambda (f) (push (future-state f) seen))
                      (list running queued)
                      :timeout +guard+)
        (ok (set= '(:done :cancelled) seen))))))

(deftest as-completed-give-up
  (with-pool (ex :workers 1)
    (let* ((release (make-latch))
           (f (executor-submit ex (blocker release :b))))
      (ok (null (handler-bind ((future-timeout
                                 (lambda (c)
                                   (declare (ignore c))
                                   (invoke-restart 'give-up))))
                  (as-completed (lambda (x) (declare (ignore x))) (list f)
                                :timeout 0.05)))))))

(deftest shutdown-pending-futures-wait-nil-then-join
  (with-pool (ex :workers 2)
    (let* ((release (make-latch))
           (fs (loop for i below 4
                     collect (let ((i i))
                               (executor-submit ex (lambda ()
                                                     (latch-wait release)
                                                     i))))))
      (executor-shutdown ex :wait nil)
      (ok (not (executor-running-p ex)))
      (latch-open release)
      (executor-shutdown ex :wait t)
      (ok (every #'future-done-p fs))
      (ok (equal '(0 1 2 3) (mapcar #'future-value fs))))))
