"""Gold outcomes for cl-stack-executors futures, from concurrent.futures.

Run from the repo root:
    uv run --no-project python tests/parity/gen_futures_gold.py

Writes tests/parity/futures-gold.sexp. Stdlib only. Gold holds outcomes and
sets, never completion orders. Sync is by threading.Event; the only short
timeouts are in the timeout scenarios.
"""

import concurrent.futures as cf
import sys
import threading
from pathlib import Path

SHORT = 0.05
OUT = Path(__file__).with_name("futures-gold.sexp")


class Boom(Exception):
    pass


def blocker(event, value=None):
    def run():
        event.wait()
        return value

    return run


def started_then_block(started, release, value=None):
    def run():
        started.set()
        release.wait()
        return value

    return run


def pool(n=1):
    return cf.ThreadPoolExecutor(max_workers=n)


def scenario_value():
    with pool() as ex:
        f = ex.submit(lambda: 42)
        v = f.result()
        return {"value": v, "done": f.done(), "cancelled": f.cancelled(),
                "exception-nil": f.exception() is None}


def scenario_error_identity():
    err = Boom("boom")

    def bad():
        raise err

    with pool() as ex:
        f = ex.submit(bad)
        cf.wait([f])
        try:
            f.result()
            raised = None
        except Boom as e:
            raised = e
        return {"raised": raised is not None, "same-object": raised is err,
                "exception-same": f.exception() is err, "done": f.done(),
                "cancelled": f.cancelled()}


def scenario_timeout_then_wait():
    release = threading.Event()
    with pool() as ex:
        f = ex.submit(blocker(release, 7))
        try:
            f.result(timeout=SHORT)
            timed_out = False
        except cf.TimeoutError:
            timed_out = True
        done_after_timeout = f.done()
        release.set()
        return {"timed-out": timed_out, "done-after-timeout": done_after_timeout,
                "value-after-release": f.result()}


def scenario_cancel_pending():
    started, release = threading.Event(), threading.Event()
    with pool(1) as ex:
        running = ex.submit(started_then_block(started, release, 1))
        started.wait()
        queued = ex.submit(lambda: 2)
        cancel_queued = queued.cancel()
        cancel_running = running.cancel()
        try:
            queued.result()
            queued_raised = None
        except cf.CancelledError:
            queued_raised = "cancelled"
        state = {"cancel-pending": cancel_queued,
                 "cancelled-p": queued.cancelled(), "done-p": queued.done(),
                 "value-raises": queued_raised,
                 "cancel-running": cancel_running}
        release.set()
        state["running-value"] = running.result()
        state["running-cancelled-p"] = running.cancelled()
        state["cancel-done"] = running.cancel()
        return state


def scenario_map_order():
    with pool(3) as ex:
        return {"values": list(ex.map(lambda x: x * x, [1, 2, 3, 4, 5]))}


def scenario_map_error():
    def f(x):
        if x == 3:
            raise Boom(x)
        return x * x

    with pool(2) as ex:
        got = []
        raised = False
        try:
            for v in ex.map(f, [1, 2, 3, 4]):
                got.append(v)
        except Boom:
            raised = True
        return {"values-before-error": got, "raised": raised}


def scenario_map_error_cancels_rest():
    # 1 worker: item 0 fails, item 1 blocks until after map has raised.
    # Items 2 and 3 are still queued when map cancels the rest: never run.
    release = threading.Event()
    ran = set()
    lock = threading.Lock()

    def f(x):
        with lock:
            ran.add(x)
        if x == 0:
            raise Boom(x)
        if x == 1:
            release.wait()
        return x

    ex = pool(1)
    raised = False
    try:
        list(ex.map(f, [0, 1, 2, 3]))
    except Boom:
        raised = True
    release.set()
    ex.shutdown(wait=True)
    # Item 1 may or may not start before the cancel: gold only 2 and 3.
    return {"raised": raised, "never-ran": [x for x in (2, 3) if x not in ran],
            "ran-includes": [x for x in (0,) if x in ran]}


def scenario_as_completed_sets():
    release = threading.Event()
    with pool(3) as ex:
        a = ex.submit(lambda: "a")
        b = ex.submit(blocker(release, "b"))
        c = ex.submit(lambda: "c")
        cf.wait([a, c])
        release.set()
        seen = [f.result() for f in cf.as_completed([a, b, c, a])]
        return {"yielded": sorted(seen), "count": len(seen)}


def scenario_as_completed_timeout():
    release = threading.Event()
    with pool(2) as ex:
        a = ex.submit(lambda: "a")
        b = ex.submit(blocker(release, "b"))
        cf.wait([a])
        seen = []
        timed_out = False
        try:
            for f in cf.as_completed([a, b], timeout=SHORT):
                seen.append(f.result())
        except cf.TimeoutError:
            timed_out = True
        release.set()
        return {"yielded-before-timeout": sorted(seen), "timed-out": timed_out}


def scenario_wait_modes():
    release = threading.Event()

    def bad():
        raise Boom()

    with pool(3) as ex:
        a = ex.submit(lambda: "a")
        b = ex.submit(blocker(release, "b"))
        c = ex.submit(bad)
        cf.wait([a, c])
        names = {a: "a", b: "b", c: "c"}

        def split(r):
            return (sorted(names[f] for f in r.done),
                    sorted(names[f] for f in r.not_done))

        all_done, all_not = split(cf.wait([a, b, c], timeout=SHORT))
        first_done, _ = split(cf.wait([a, b, c],
                                      return_when=cf.FIRST_COMPLETED))
        exc_done, exc_not = split(cf.wait([b, c],
                                          return_when=cf.FIRST_EXCEPTION))
        release.set()
        fin_done, fin_not = split(cf.wait([a, b, c]))
        return {"all-timeout-done": all_done, "all-timeout-not-done": all_not,
                "first-completed-includes": first_done,
                "first-exception-done": exc_done,
                "first-exception-not-done": exc_not,
                "all-done": fin_done, "all-not-done": fin_not}


def scenario_shutdown_drains():
    started, release = threading.Event(), threading.Event()
    ex = pool(1)
    first = ex.submit(started_then_block(started, release, 0))
    started.wait()
    queued = [ex.submit(lambda i=i: i) for i in (1, 2, 3)]
    t = threading.Thread(target=lambda: ex.shutdown(wait=True))
    t.start()
    release.set()
    t.join()
    return {"values": [first.result()] + [f.result() for f in queued],
            "cancelled": [f.cancelled() for f in queued]}


def scenario_shutdown_cancel_futures():
    started, release = threading.Event(), threading.Event()
    ex = pool(1)
    first = ex.submit(started_then_block(started, release, 0))
    started.wait()
    queued = [ex.submit(lambda i=i: i) for i in (1, 2)]
    ex.shutdown(wait=False, cancel_futures=True)
    queued_cancelled = [f.cancelled() for f in queued]
    release.set()
    value = first.result()
    try:
        ex.submit(lambda: 9)
        submit_after = "ok"
    except RuntimeError:
        submit_after = "shutdown-error"
    return {"queued-cancelled": queued_cancelled, "running-value": value,
            "submit-after-shutdown": submit_after}


def scenario_done_callbacks():
    release = threading.Event()
    calls = []
    lock = threading.Lock()

    def cb(tag):
        def run(f):
            with lock:
                calls.append((tag, f.result()))
        return run

    with pool(1) as ex:
        f = ex.submit(blocker(release, 5))
        f.add_done_callback(cb("before"))
        release.set()
        cf.wait([f])
        f.add_done_callback(cb("after"))
        with lock:
            got = sorted(calls)
    return {"calls": [[t, v] for t, v in got]}


SCENARIOS = [
    ("value", scenario_value),
    ("error-identity", scenario_error_identity),
    ("timeout-then-wait", scenario_timeout_then_wait),
    ("cancel-pending", scenario_cancel_pending),
    ("map-order", scenario_map_order),
    ("map-error", scenario_map_error),
    ("map-error-cancels-rest", scenario_map_error_cancels_rest),
    ("as-completed-sets", scenario_as_completed_sets),
    ("as-completed-timeout", scenario_as_completed_timeout),
    ("wait-modes", scenario_wait_modes),
    ("shutdown-drains", scenario_shutdown_drains),
    ("shutdown-cancel-futures", scenario_shutdown_cancel_futures),
    ("done-callbacks", scenario_done_callbacks),
]


def sexp(x):
    if x is True:
        return "t"
    if x is False or x is None:
        return "nil"
    if isinstance(x, (int, float)):
        return repr(x)
    if isinstance(x, str):
        if x.replace("-", "").isalnum() and not x[0].isdigit():
            return ":" + x
        return '"' + x.replace("\\", "\\\\").replace('"', '\\"') + '"'
    if isinstance(x, dict):
        return "(" + " ".join(f":{k} {sexp(v)}" for k, v in x.items()) + ")"
    if isinstance(x, (list, tuple)):
        return "(" + " ".join(sexp(v) for v in x) + ")"
    raise TypeError(x)


def main():
    lines = [";;; Generated by tests/parity/gen_futures_gold.py",
             f";;; Python {sys.version.split()[0]} concurrent.futures. Do not edit.",
             "("]
    for name, fn in SCENARIOS:
        lines.append(f" (:{name} . {sexp(fn())})")
    lines.append(")")
    OUT.write_text("\n".join(lines) + "\n")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
