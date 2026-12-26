# cl-stack-executors

MIT. Thread pools and futures — Java `Executor` / Python `concurrent.futures`.

Package: `cl-stack-executors` (nick `stack-executors`).

**Not** part of [`event-protocol`](https://github.com/egao1980/event-protocol).
`event-protocol:submit` takes `:executor` as a **function of one thunk** (or
`nil` → backend default). This library is what backends *may* plug in for that
default — same relationship as `concurrent.futures` next to asyncio.

Per-instance pools. Do not share one process-global pool across event loops.

## API

```lisp
(make-thread-pool &key (workers 4) (max-workers workers) (keep-alive 60) name)
                                           ; bounded workers, unbounded FIFO
(make-inline-executor)                     ; caller thread (tests)

(executor-submit executor thunk)
(executor-shutdown executor &key (wait t) cancel-futures) ; drains the queue
(executor-running-p executor)
(executor-length executor)                 ; queued, not running; NIL if unknown

(executor-runner executor)                 ; → (lambda (thunk) (executor-submit …))
```

### Blocking sections ([#4](https://github.com/egao1980/cl-stack-executors/issues/4))

A task that waits for other tasks of its own pool holds a worker while it
waits. Nest that deeper than the pool has workers and nothing runs any more. A
pool with `:max-workers` above `:workers` starts another thread for a queued
task while a worker is blocked:

```lisp
(make-thread-pool :workers 2 :max-workers 16)

(call-blocking thunk)                      ; THUNK waits; → its values
(with-blocking-section (&body body))       ; the same, as a macro
(thread-pool-stats pool)                   ; → (:threads n :idle n :blocked n :queued n :peak n)
```

**When to use one:** around a wait that only ends when another task of the same
pool has run: a queue, a promise, a condition variable or a latch another task
feeds. Waits on futures (`future-value`, `future-condition`, `pmap`,
`wait-all`, `as-completed`) are sections already. Computing is not waiting: do
not wrap it. Plain I/O works without one; a section there keeps `:workers`
tasks running meanwhile, at the price of more threads. Hold no lock that the
other tasks need.

- At most `:workers` tasks run side by side, blocked ones aside; right after a
  section ends there can be one more until a task finishes.
- `:max-workers` counts every thread, blocked ones too. Threads beyond
  `:workers` leave after `:keep-alive` idle seconds.
- **At the cap** the pool does not deadlock silently: `thread-pool-saturated`
  (an `executor-error`) is signalled when a section would leave queued tasks
  with every thread blocked, and by `executor-submit` when every thread is
  blocked already (the task is not queued). Restart `continue` waits, or queues,
  all the same: right when something outside the pool ends the wait.
- Nested sections count once. An error or a non-local exit ends the section.
  Outside a pool thread `call-blocking` is `funcall`.
- Default: `:max-workers` = `:workers`, a fixed pool as before. Sections are
  counted in the stats, no thread is added and nothing is signalled.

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

Threads, locks and semaphores come from
[`concurrency-protocol`](https://github.com/egao1980/concurrency-protocol), not
`bordeaux-threads` (since 0.3.0). Workers no longer get
`bt:*default-special-bindings*`; use
`concurrency-protocol:*default-special-bindings*`.

## Tests

```bash
cl-repo test
```

## Publish

```bash
gh workflow run publish-checkout.yml -R egao1980/cl-stack-executors
```
