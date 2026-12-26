"""Windowless Windows task entry point. No credential in argv or task XML."""
import argparse
import json
import re
import sys
from datetime import datetime, timezone

from meshlib import journal, journal_service, state, transport


def validate(start, *, staging=False):
    if journal.cutoff(start) != start or start == journal.START:
        raise transport.Failure("expected explicit UTC handover time")
    key = (state.ROOT / "journal.key").read_text("ascii").strip()
    if not re.fullmatch("[A-Za-z0-9]{32,128}", key) or key == transport.secret():
        raise transport.Failure("invalid journal key")
    lab = state.ROOT / "phase2" / "mesh-lab.key"
    if lab.exists() and key == lab.read_text("ascii").strip():
        raise transport.Failure("test credential rejected")
    peers = json.loads((state.ROOT / "journal-peers.json").read_text("utf-8-sig"))
    if not isinstance(peers, list) or len(peers) != 3 or len(set(peers)) != 3:
        raise transport.Failure("expected three unique peers")
    for peer in peers:
        transport.endpoint(peer)
    if not staging and (state.HOME / "bridge" / "mesh_sync.py").exists():
        raise transport.Failure("retire legacy driver before unattended operation")
    return key


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start-after", required=True)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--staged", action="store_true")
    args = parser.parse_args()
    try:
        if args.staged and state.ROOT.name != "live":
            if not args.check:
                return 0
            state.ROOT = state.ROOT / "live"
        token = validate(args.start_after, staging=args.staged and args.check)
        if args.check:
            return 0
        active=state.ROOT/"history.active"
        pending=state.ROOT/"history.pending"
        if pending.exists() and not active.exists():
            from threading import Event
            promote=Event()
            result=journal_service.run(start=args.start_after, token=token,promote=promote)
            if not promote.is_set() or not pending.exists():
                return result
            from upgrade_history import finalize
            finalize()
        options = {"history":True} if active.is_file() else {}
        return journal_service.run(start=args.start_after, token=token, **options)
    except Exception as exc:
        if not args.check and state.ROOT.is_dir():
            # Single bounded failure report, no exception message or private fields.
            report = dict(at=datetime.now(timezone.utc).isoformat(), error=type(exc).__name__)
            (state.ROOT / "journal-last-failure.json").write_text(json.dumps(report), "ascii")
        if sys.stderr:
            print(type(exc).__name__, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
