import argparse
from pathlib import Path
from . import VERSION, daemon, dashboard, doctor, state, updater


def main():
    parser = argparse.ArgumentParser(prog="mesh")
    parser.add_argument("--version", action="version", version=VERSION)
    commands = parser.add_subparsers(dest="mode")
    for name in ("check", "prepare", "once", "run", "stop", "status", "rollback"):
        commands.add_parser(name)
    commands.add_parser("doctor").add_argument("--remote", action="store_true")
    commands.add_parser("compare").add_argument("--since", required=True)
    commands.add_parser("pack").add_argument("archive", type=Path)
    for name in ("verify", "upgrade"):
        sub = commands.add_parser(name)
        sub.add_argument("archive", type=Path)
        sub.add_argument("--sha256", required=True)
    args = parser.parse_args()
    mode = args.mode
    if mode in (None, "check", "doctor"):
        return doctor.check(getattr(args, "remote", False))
    if mode == "prepare":
        with state.legacy_guard():
            state.prepare(state.migration_sources())
    elif mode in ("once", "run"):
        return daemon.serve(mode == "once")
    elif mode == "stop":
        daemon.halt()
    elif mode == "status":
        dashboard.show()
    elif mode == "compare":
        return doctor.compare(args.since)
    elif mode == "pack":
        print(updater.pack(args.archive))
    elif mode == "verify":
        print(updater.release(args.archive, args.sha256))
    else:
        with state.exclusive():
            if mode == "rollback":
                updater.rollback()
            else:
                print(updater.release(args.archive, args.sha256, True))
    return 0
