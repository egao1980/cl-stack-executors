(defpackage #:cl-stack-executors/promises
  (:use #:cl #:cl-stack-executors)
  (:nicknames #:stack-executors-promises)
  (:export #:future-promise
           #:submit-promise))

(in-package #:cl-stack-executors/promises)
