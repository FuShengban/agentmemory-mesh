import argparse
from pathlib import Path
from . import VERSION, daemon, dashboard, doctor, state, updater


def main():
    parser = argparse.ArgumentParser(prog="mesh")
    parser.add_argument("--version", action="version", version=VERSION)
    commands = parser.add_subparsers(dest="mode")
    commands.add_parser("journal-run").add_argument("--start-after", required=True)
    commands.add_parser("journal-compare")
    for name in ("journal-status", "check", "prepare", "once", "run", "stop", "status", "rollback"):
        commands.add_parser(name)
    commands.add_parser("doctor").add_argument("--remote", action="store_true")
    commands.add_parser("profile").add_argument("--since", required=True)
    audit = commands.add_parser("audit")
    audit.add_argument("--since", required=True)
    audit.add_argument("--rehearse", action="store_true")
    audit.add_argument("--journal-trial", action="store_true")
    source = audit.add_mutually_exclusive_group()
    source.add_argument("--legacy", action="store_true")
    source.add_argument("--registered-pin")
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
    if mode in ("journal-run", "journal-status", "journal-compare"):
        from . import journal_service
        if mode == "journal-compare":
            return journal_service.compare_history()
        if mode == "journal-run":
            return journal_service.run(start=args.start_after)
        journal_service.show()
        return 0
    if mode == "prepare":
        with state.legacy_guard():
            state.prepare(state.migration_sources())
    elif mode in ("once", "run"):
        return daemon.serve(mode == "once")
    elif mode == "stop":
        daemon.halt()
    elif mode == "status":
        dashboard.show()
    elif mode == "profile":
        doctor.profile(args.since)
    elif mode == "audit":
        if args.registered_pin:
            from .conflict import digest
            peers = state.registered()
            if not peers or digest(sorted(peers)) != args.registered_pin:
                raise state.Failure("unrecognized registered peers")
        else:
            peers = state.migration_sources() if args.legacy else dict(state.jobs())
        return doctor.audit(peers, args.since, rehearse=args.rehearse, trial=args.journal_trial)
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
