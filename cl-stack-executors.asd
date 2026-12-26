(defsystem "cl-stack-executors"
  :version "0.3.0"
  :description "Thread pools and futures (Java Executor / Python concurrent.futures)"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "concurrency-protocol" "0.4.1") (:version "atomic-protocol" "0.2.0"))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "conditions")
               (:file "future")
               (:file "executor")
               (:file "inline")
               (:file "thread-pool"))
  ;; Both suites run, then one verdict (a failing first suite must not hide
  ;; the second).
  :in-order-to ((test-op (load-op "cl-stack-executors/tests"
                                  "cl-stack-executors/promises/tests")))
  :perform (test-op (o c)
             (let ((results
                     (mapcar (lambda (s) (symbol-call :rove :run s))
                             '("cl-stack-executors/tests"
                               "cl-stack-executors/promises/tests"))))
               (unless (every #'identity results)
                 (error "tests failed for ~A" (component-name c)))))
  :properties
  (:cl-repo (:provides ("cl-stack-executors" "cl-stack-executors/promises"))))

(defsystem "cl-stack-executors/tests"
  :depends-on ("cl-stack-executors" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2"))
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "support")
               (:file "executor-test")
               (:file "future-test")
               (:file "blocking-test")
               (:file "parity-test")
               (:static-file "parity/futures-gold.sexp")
               (:static-file "parity/gen_futures_gold.py"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))

;;; Futures → event-protocol promises. Blackbird + event-protocol stay out of
;;; the core system.
(defsystem "cl-stack-executors/promises"
  :description "Futures as event-protocol (Blackbird) promises"
  :depends-on ("cl-stack-executors" "event-protocol" "event-protocol/promises"
               "blackbird")
  :serial t
  :pathname "src"
  :components ((:file "promises-package")
               (:file "promises"))
  :in-order-to ((test-op (test-op "cl-stack-executors/promises/tests"))))

(defsystem "cl-stack-executors/promises/tests"
  :depends-on ("cl-stack-executors/promises" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2"))
  :pathname "tests/promises"
  :serial t
  :components ((:file "package")
               (:file "promises-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
