"""Foreground process supervised by Windows Task Scheduler."""
import os
from threading import Event, Thread
from contextlib import closing
from . import core, scheduler, state

STOP = state.ROOT / "stop"
PID = state.ROOT / "daemon.pid"


def monitor(stop):
    while not stop.wait(1):
        if STOP.exists():
            stop.set()


def serve(once=False):
    jobs = state.jobs()
    with state.exclusive(), state.legacy_guard():
        stop = Event()
        STOP.unlink(missing_ok=True)
        PID.write_text(str(os.getpid()))
        Thread(target=monitor, args=(stop,), daemon=True).start()
        try:
            with closing(state.connect(state.DB)) as db:
                core.index_local(db, jobs, stop)
            if stop.is_set():
                return 0
            return scheduler.run(jobs, stop, once)
        finally:
            stop.set()
            PID.unlink(missing_ok=True)
            STOP.unlink(missing_ok=True)


def halt():
    if not PID.exists():
        raise state.Failure("no daemon pid")
    STOP.touch()
