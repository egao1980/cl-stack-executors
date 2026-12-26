(defpackage #:cl-stack-executors/promises/tests
  (:use #:cl #:rove #:cl-stack-executors #:cl-stack-executors/promises)
  (:import-from #:event-protocol
                #:event-backend #:event-loop #:event-handle
                #:event-handle-canceled-p #:make-event-loop #:defer #:sleep*
                #:stop #:wake #:wake-call #:with-event-backend
                #:with-event-loop-var)
  (:import-from #:event-protocol/promises #:await)
  (:local-nicknames (#:cp #:concurrency-protocol)
                    (#:ev #:event-protocol)))

(in-package #:cl-stack-executors/promises/tests)
