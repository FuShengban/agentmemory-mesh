import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from threading import Event, Thread

from . import core, state
from .transport import Failure, Removed, events, request


def reason(exc):
    return str(exc) if isinstance(exc, Failure) else type(exc).__name__


def stream_status(db, peer, outcome, events=0, accepted=0):
    with db:
        db.execute("""INSERT INTO stream VALUES(?,?,?,?,?) ON CONFLICT(peer) DO UPDATE SET
                   checked=excluded.checked, outcome=excluded.outcome,
                   events=stream.events+excluded.events, accepted=stream.accepted+excluded.accepted""",
                   (peer, state.stamp(datetime.now(timezone.utc)), outcome, events, accepted))


def watch(peer, wake, stop, stream, connected, api):
    with closing(state.connect(state.DB)) as db:
        while not stop.is_set():
            try:
                for frame in stream(peer):
                    if stop.is_set():
                        return
                    if frame == b"connected":
                        connected.set()
                        stream_status(db, peer, "connected")
                    elif isinstance(frame, dict):
                        accepted = core.apply_events(db, peer, frame, api, stop)
                        stream_status(db, peer, "event", sum(map(len, frame.values())), accepted)
                    elif isinstance(frame, Removed) or frame in {b"memory", b"action", b"semantic", b"procedural"}:
                        wake.set()
                if not stop.is_set():
                    if connected.is_set():
                        wake.set()
                    stream_status(db, peer, "disconnected")
            except Exception as exc:
                if connected.is_set():
                    wake.set()
                stream_status(db, peer, reason(exc))
            finally:
                connected.clear()
            stop.wait(60)


def wait_idle(wake, stop, connected, elapsed=60):
    began = time.monotonic()
    while not stop.is_set():
        if time.monotonic() - began >= (900 if connected.is_set() else 300):
            break
        if wake.wait(1):
            stop.wait(max(3, 60 - elapsed - (time.monotonic() - began)))
            break


def worker(peer, start, stop, once, api=request, stream=events):
    wake, connected = Event(), Event()
    if not once:
        Thread(target=watch, args=(peer, wake, stop, stream, connected, api), daemon=True).start()
    delay, failed = 15, False
    fresh = (core.boundary(), None, None)
    pending = False
    with closing(state.connect(state.DB)) as db:
        while not stop.is_set():
            began = time.monotonic()
            stats = [0] * 4
            try:
                if pending and wake.is_set():
                    wake.clear()
                    stats, _ = core.sync(db, peer, fresh, api, lane="recent:", pages=1, stop=stop)
                else:
                    wake.clear()
                counts, done = core.sync(db, peer, start, api, pages=None if once else 1, stop=stop)
                stats = [a+b for a, b in zip(stats, counts)]
                pending = not done
                outcome = "ok" if done else "paging"
                if done:
                    fresh = (core.boundary(), None, None)
                    with db:
                        db.execute("DELETE FROM progress WHERE peer=?", ("recent:" + peer,))
                        db.execute("DELETE FROM cursors WHERE peer=?", ("recent:" + peer,))
                ok = True
            except Exception as exc:
                outcome = reason(exc)
                ok = False
            if stop.is_set():
                return False
            elapsed = round(time.monotonic() - began, 2)
            with db:
                db.execute("INSERT OR REPLACE INTO status VALUES(?,?,?,?,?,?,?,?)",
                           (peer, state.stamp(datetime.now(timezone.utc)), outcome, elapsed, *stats))
            if sys.stderr and (once or failed == ok):
                print(f"{peer}: {outcome} ({elapsed}s)", file=sys.stderr, flush=True)
            if once:
                return ok
            failed = not ok
            if failed:
                stop.wait(delay)
                delay = min(900, delay * 2)
                continue
            delay = 15
            if pending:
                stop.wait(0.25)
                continue
            # Coalesce bursts. A notification during export stays set.
            # Memory events bypass this throttle. Bursts of other notifications
            # must not force continuous full-collection scans.
            wait_idle(wake, stop, connected, elapsed)


def run(jobs, stop, once, api=request, stream=events):
    with closing(state.connect(state.DB)):
        pass
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        tasks = [pool.submit(worker, p, s, stop, once, api, stream) for p, s in jobs]
        try:
            while not stop.wait(0.25):
                for task in tasks:
                    if task.done():
                        task.result()  # Propagate worker faults before waiting for other daemons.
                if all(t.done() for t in tasks):
                    return int(not all(t.result() for t in tasks))
            return 0
        finally:
            stop.set()
            with core.merge:
                pass  # Drain in-flight event writes before releasing the process lock.
