# cl-stack-executors

MIT. BT thread pools — Java `Executor` / Python `concurrent.futures`.

Package: `cl-stack-executors` (nick `stack-executors`).

**Not** part of [`event-protocol`](https://github.com/egao1980/event-protocol).
`event-protocol:submit` takes `:executor` as a **function of one thunk** (or
`nil` → backend default). This library is what backends *may* plug in for that
default — same relationship as `concurrent.futures` next to asyncio.

Per-instance pools. Do not share one process-global pool across event loops.

## API

```lisp
(make-thread-pool &key (workers 4) name)   ; bounded workers, unbounded FIFO
(make-inline-executor)                     ; caller thread (tests)

(executor-submit executor thunk)
(executor-shutdown executor &key (wait t) cancel-futures) ; drains the queue
(executor-running-p executor)
(executor-length executor)                 ; queued, not running; NIL if unknown

(executor-runner executor)                 ; → (lambda (thunk) (executor-submit …))
```

### Futures ([#2](https://github.com/egao1980/cl-stack-executors/issues/2))

```lisp
(executor-submit executor thunk)           ; → future; task errors stored in it
(future-value f &key timeout)              ; re-signals the task's own condition
(future-condition f &key timeout)
(future-state f) (future-done-p f) (future-cancelled-p f)
(future-cancel f)                          ; only before start
(future-add-done-callback f fn)
(pmap executor fn list &key timeout)
(wait-all futures &key timeout return-when) ; → done, not-done
(as-completed fn futures &key timeout)
```

A task's `serious-condition` (not only `error`) is stored in its future. A task
that leaves with `abort` or a `throw` fails its future (`executor-error`) and
the worker goes on; a worker thread that is killed is replaced while the pool
runs. A done callback that signals or aborts is warned about; the others
still run.

Timeouts signal `future-timeout` with restarts `keep-waiting` / `give-up` /
`use-value`; a cancelled future signals `future-cancelled` (`use-value`).
`wait-all` never signals on timeout.
`cl-stack-executors/promises`: `future-promise`, `submit-promise`
(event-protocol Blackbird promises). Brief:
[concurrency.md](https://github.com/egao1980/cl-stack/blob/main/docs/capabilities/concurrency.md#futures-and-pmap-cl-stack-executors).

```lisp
;; event-protocol :executor
(event:submit backend loop thunk
              :callback #'on-loop
              :executor (stack-executors:executor-runner pool))
```

One BT pin: `bordeaux-threads` 0.9.4 (OCI via cl-stack-systems).

## Tests

```bash
sbcl --eval '(asdf:load-asd "cl-stack-executors.asd")' \
     --eval '(asdf:test-system "cl-stack-executors")'
```

## Publish

```bash
gh workflow run publish-checkout.yml -R egao1980/cl-stack-executors
```
