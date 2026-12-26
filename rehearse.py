"""Read one local handover window, replay into an isolated, initially offline peer."""
import argparse
import json
from contextlib import closing
from time import monotonic

from meshlib import journal, replica, transport


def readonly(host, route):
    if host != transport.LOCAL or not route.startswith(("export?", "crystals?limit=")):
        raise transport.Failure("unexpected rehearsal route")
    return transport.request(host, route)


def trial(start, reader=readonly):
    crystals = {}
    writes = 0

    def sink(host, route, body=None):
        nonlocal writes
        if host == transport.LOCAL:
            if route.startswith("crystals?limit="):
                return dict(success=True, crystals=list(crystals.values()))
            if route == "import" and body["strategy"] == "skip":
                for row in body["exportData"]["crystals"]:
                    crystals.setdefault(row["id"], row)
                    writes += 1
                return dict(success=True, strategy="skip")
            if route == "receive":
                n = sum(map(len, body.values()))
                writes += n
                return dict(success=True, accepted=n)
        raise transport.Failure("unexpected simulation route")

    begin = monotonic()
    with closing(journal.Journal(":memory:", reader, start=start, scan_crystals=True)) as src, \
            closing(journal.Journal(":memory:", sink, start=start)) as dst:
        def exchange(audit=False):
            return replica.pull(dst, "source", lambda m: replica.serve(src, m), audit=audit)

        # Simulate the peer going offline just before the first change.
        dst.save("source", src.meta()[0], 0, 1e12)
        while not src.scan_page(True):
            pass
        elapsed = monotonic() - begin
        counts = dict(src.db.execute("SELECT scope,count(*) FROM current_rows GROUP BY scope"))
        while exchange()["pending"]:
            pass
        initial = writes
        result = exchange(True)
        blocked = sum(node.db.execute("SELECT count(*) FROM " + table).fetchone()[0]
                      for node in (src, dst) for table in ("variants", "crystal_conflicts"))
        editions = dst.db.execute("SELECT count(*) FROM crystal_alternatives").fetchone()[0]
        ok = (src.manifest() == dst.manifest() and not blocked and not result["pending"]
              and initial == writes and initial + editions == sum(counts.values()))
        return dict(start=src.start, scan_seconds=round(elapsed, 2), records=counts,
                    simulated_writes=initial, mesh_only_editions=editions,
                    replay=writes-initial, conflicts=blocked, ok=ok)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--start-after", required=True)
    args = parser.parse_args()
    if transport.request(transport.LOCAL, "health").get("version") != "0.9.40":
        raise SystemExit("unexpected AgentMemory version")
    report = trial(args.start_after)
    print(json.dumps(report))
    raise SystemExit(0 if report["ok"] else 1)
