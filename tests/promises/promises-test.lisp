(in-package #:cl-stack-executors/promises/tests)

;;; Minimal loop for the bridge: a locked queue, so WAKE-CALL from a pool
;;; worker thread is safe (event-protocol's null-backend is single-threaded).

(defclass locked-backend (event-backend) ()
  (:default-initargs :name "locked"))

(defclass locked-loop (event-loop)
  ((lock :initform (bt:make-lock "locked-loop") :reader %lock)
   (running :initform nil :accessor %running)
   (queue :initform '() :accessor %queue)
   ;; (due-internal-time handle . function), for SLEEP*
   (timers :initform '() :accessor %timers)))

(defmethod make-event-loop ((backend locked-backend) &key)
  (make-instance 'locked-loop :backend backend))

(defmethod defer ((backend locked-backend) (loop locked-loop) function &key)
  (let ((h (make-instance 'event-handle :loop loop)))
    (bt:with-lock-held ((%lock loop))
      (setf (%queue loop) (nconc (%queue loop) (list (cons h function)))))
    h))

(defmethod sleep* ((backend locked-backend) (loop locked-loop) seconds &key callback)
  ;; the callback runs after SECONDS, as event-protocol's SLEEP* says
  (let ((h (make-instance 'event-handle :loop loop))
        (due (+ (get-internal-real-time)
                (round (* seconds internal-time-units-per-second)))))
    (bt:with-lock-held ((%lock loop))
      (push (list* due h (or callback (lambda ()))) (%timers loop)))
    h))

(defun %next-item (loop)
  "Under LOOP's lock: the next queued item, else a due timer, else NIL.
   Second value: true while timers are still pending."
  (bt:with-lock-held ((%lock loop))
    (setf (%timers loop)
          (remove-if (lambda (timer) (event-handle-canceled-p (second timer)))
                     (%timers loop)))
    (let ((item (pop (%queue loop))))
      (if item
          (values item t)
          (let ((due (find-if (lambda (timer) (<= (first timer) (get-internal-real-time)))
                              (%timers loop))))
            (when due
              (setf (%timers loop) (remove due (%timers loop))))
            (values (and due (cdr due)) (and (%timers loop) t)))))))

(defmethod ev:run ((backend locked-backend) (loop locked-loop) &key (stop-when-idle t))
  (setf (%running loop) t)
  (with-event-loop-var (loop)
    (loop while (%running loop)
          do (multiple-value-bind (item pending) (%next-item loop)
               (cond (item
                      (unless (event-handle-canceled-p (car item))
                        (funcall (cdr item))))
                     ;; a pending timer keeps the loop alive
                     ((and stop-when-idle (not pending)) (setf (%running loop) nil))
                     (t (sleep 0.001))))))
  loop)

(defmethod stop ((backend locked-backend) (loop locked-loop))
  (setf (%running loop) nil)
  loop)

(defmethod wake ((backend locked-backend) (loop locked-loop))
  loop)

(defmethod wake-call ((backend locked-backend) (loop locked-loop) function)
  (defer backend loop function)
  loop)

(defmacro with-locked-loop ((loop) &body body)
  (let ((backend (gensym "BACKEND")))
    `(let* ((,backend (make-instance 'locked-backend))
            (,loop (make-event-loop ,backend)))
       (with-event-backend (,backend)
         (with-event-loop-var (,loop)
           ,@body)))))

(define-condition bridge-boom (error) ())

(deftest future-promise-resolves-inline
  (with-locked-loop (loop)
    (let ((f (executor-submit (make-inline-executor) (lambda () 42))))
      (ok (eql 42 (await (future-promise f loop) :timeout 10))))))

(deftest future-promise-rejects-with-same-condition
  (with-locked-loop (loop)
    (let* ((err (make-condition 'bridge-boom))
           (f (executor-submit (make-inline-executor) (lambda () (error err)))))
      (ok (eq err (handler-case (await (future-promise f loop) :timeout 10)
                    (bridge-boom (e) e)))))))

(deftest submit-promise-on-pool
  (with-locked-loop (loop)
    (let ((ex (make-thread-pool :workers 2 :name "promise-test")))
      (unwind-protect
           (ok (equal '(1 4 9)
                      (mapcar (lambda (x)
                                (await (submit-promise ex loop (lambda () (* x x)))
                                       :timeout 10))
                              '(1 2 3))))
        (executor-shutdown ex :wait t)))))

(deftest future-promise-cancelled
  (with-locked-loop (loop)
    (let ((ex (make-thread-pool :workers 1 :name "promise-cancel"))
          (lock (bt:make-lock)) (cvar (bt:make-condition-variable))
          (released nil) (started nil))
      (unwind-protect
           (progn
             (executor-submit ex (lambda ()
                                   (bt:with-lock-held (lock)
                                     (setf started t)
                                     (bt:condition-notify cvar)
                                     (loop until released
                                           do (bt:condition-wait cvar lock :timeout 0.5)))))
             (bt:with-lock-held (lock)
               (loop until started do (bt:condition-wait cvar lock :timeout 0.5)))
             (let ((f (executor-submit ex (lambda () :never))))
               (future-cancel f)
               (ok (typep (handler-case (await (future-promise f loop) :timeout 10)
                            (future-cancelled (c) c))
                          'future-cancelled))))
        (bt:with-lock-held (lock)
          (setf released t)
          (bt:condition-notify cvar))
        (executor-shutdown ex :wait t)))))
