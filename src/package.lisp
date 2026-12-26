(defpackage #:cl-stack-executors
  (:use #:cl)
  (:nicknames #:stack-executors)
  (:local-nicknames (#:cp #:concurrency-protocol))
  (:export
   #:executor
   #:executor-p
   #:executor-submit
   #:executor-shutdown
   #:executor-running-p
   #:executor-length
   #:executor-runner
   #:make-thread-pool
   #:thread-pool
   #:thread-pool-p
   #:thread-pool-workers
   #:make-inline-executor
   #:inline-executor
   #:inline-executor-p
   #:executor-error
   #:executor-error-executor
   #:executor-error-message
   #:executor-shutdown-error
   ;; futures
   #:future
   #:future-p
   #:future-value
   #:future-condition
   #:future-done-p
   #:future-cancelled-p
   #:future-state
   #:future-cancel
   #:future-add-done-callback
   #:future-timeout
   #:future-timeout-future
   #:future-timeout-seconds
   #:future-cancelled
   #:future-cancelled-future
   #:keep-waiting
   #:give-up
   #:pmap
   #:wait-all
   #:as-completed
   #:thread-pool-max-workers
   #:thread-pool-keep-alive
   #:thread-pool-stats
   #:thread-pool-saturated
   #:call-blocking
   #:with-blocking-section))

(in-package #:cl-stack-executors)
