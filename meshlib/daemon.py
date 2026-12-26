"""Foreground process supervised by Windows Task Scheduler."""
import os
from threading import Event, Thread
from . import scheduler, state

STOP = state.ROOT / "stop"
PID = state.ROOT / "daemon.pid"


def monitor(stop):
    while not stop.wait(1):
        if STOP.exists():
            stop.set()


def serve(once=False):
    jobs = state.jobs()
    with state.exclusive():
        stop = Event()
        if once:
            return scheduler.run(jobs, stop, True)
        STOP.unlink(missing_ok=True)
        PID.write_text(str(os.getpid()))
        Thread(target=monitor, args=(stop,), daemon=True).start()
        try:
            return scheduler.run(jobs, stop, False)
        finally:
            stop.set()
            PID.unlink(missing_ok=True)
            STOP.unlink(missing_ok=True)


def halt():
    if not PID.exists():
        raise state.Failure("no daemon pid")
    STOP.touch()
