import unittest
from unittest.mock import patch

from meshlib import adapter, crystals, journal, replica, transport
from meshlib.transport import Failure, LOCAL


def crystal(i):
    return dict(id=f"c{i}", createdAt="2026-12-26T08:00:00.001Z",
                narrative=f"结晶 {i}", lessons=["one"], keyOutcomes=[],
                filesAffected=[], sourceActionIds=[f"a{i}", f"b{i}"])


class Native:
    def __init__(self, rows=()):
        self.rows = {r["id"]: r for r in rows}
        self.mode = "ok"
        self.imports = 0

    def __call__(self, base, path, data=None):
        assert base == LOCAL
        if path.startswith("export?"):
            return dict.fromkeys(adapter.SCOPES, [])
        if path.startswith("crystals?limit="):
            return dict(success=True, crystals=list(self.rows.values()))
        if path == "receive":
            assert "crystals" not in data
            return dict(success=True, accepted=sum(map(len, data.values())))
        assert path == "import" and data["strategy"] == "skip"
        export = data["exportData"]
        assert export == dict(version="0.9.40", observations={}, sessions=[],
                              memories=[], summaries=[], crystals=export["crystals"])
        self.imports += 1
        if self.mode == "reject":
            return dict(success=False)
        for r in export["crystals"]:
            if self.mode != "drop":
                self.rows.setdefault(r["id"], r)
        if self.mode == "lost":
            raise Failure("connection lost")
        return dict(success=True, strategy="skip")


class CrystalTests(unittest.TestCase):
    def test_read_only_window(self):
        import rehearse
        native = Native([crystal(1), crystal(2)])
        result = rehearse.trial(journal.START, native)
        self.assertTrue(result["ok"])
        self.assertEqual(result["simulated_writes"], 2)
        self.assertEqual(native.imports, 0)
        with self.assertRaises(Failure):
            rehearse.readonly(LOCAL, "import")
        with self.assertRaises(Failure):
            rehearse.readonly("remote", "crystals?limit=1")

    def node(self, rows=(), **kw):
        node = journal.Journal(":memory:", Native(rows), scan_crystals=True, **kw)
        self.addCleanup(node.close)
        node.scan_page()
        return node

    def pull(self, dst, src, **kw):
        return replica.pull(dst, src.meta()[0], lambda m: replica.serve(src, m), **kw)

    def test_four_way_repair_and_log_expiry(self):
        nodes = [self.node([crystal(i)], retain=2) for i in range(4)]
        for dst in nodes:
            for src in nodes:
                if src != dst:
                    self.pull(dst, src)
        a, b = nodes[:2]
        for i in range(4, 134):
            a.api.rows[f"c{i}"] = crystal(i)
        a.scan_page()
        self.assertTrue(self.pull(b, a)["reset"])
        for dst in nodes:
            if dst != a:
                self.pull(dst, a)
            dst.scan_page(True)
            self.assertEqual(dst.api.rows, a.api.rows)
            self.assertEqual(dst.manifest(), a.manifest())
            self.assertEqual(dst.meta()[1], 134)
        self.assertEqual(self.pull(b, a, audit=True)["received"], 0)

    def test_ack_waits_for_readback(self):
        a, b = self.node(), self.node()
        self.pull(b, a)
        a.api.rows["c1"] = crystal(1)
        a.scan_page()
        for mode in ("drop", "reject", "lost"):
            b.api.mode = mode
            with self.assertRaises(Failure):
                self.pull(b, a)
            self.assertEqual(b.offset(a.meta()[0])[1], 0)
            self.assertEqual(b.meta()[1], 0)
        b.api.mode = "ok"
        self.assertEqual(self.pull(b, a)["seq"], 1)
        self.assertEqual(b.api.imports, 3)

    def test_source_editions_and_id_conflicts_do_not_block_unrelated_changes(self):
        local = crystal(1)
        a = self.node([dict(local, narrative="different"),
                       dict(local, id="other", sourceActionIds=["b1", "a1"]), crystal(3)])
        b = self.node([local])
        self.assertEqual(self.pull(b, a)["conflicts"], 1)
        self.assertEqual(b.api.rows, {"c1":local, "c3":crystal(3)})
        self.assertEqual(b.db.execute("SELECT COUNT(*) FROM crystal_alternatives").fetchone()[0], 1)
        self.assertEqual(b.db.execute("SELECT COUNT(*) FROM variants").fetchone()[0], 1)

    def test_four_machines_with_independent_crystal_editions(self):
        import rehearse
        batches = [[dict(crystal(i % 4), id=f"{n}-{i}", narrative=f"{n} edition {i}")
                    for i in range(count)] for n,count in enumerate([4,6,5,4])]
        nodes = [self.node(rows) for rows in batches]
        for n, rows in enumerate(batches):
            report = rehearse.trial(journal.START, Native(rows))
            self.assertTrue(report["ok"])
            self.assertEqual(report["simulated_writes"], 4)
            self.assertEqual(report["mesh_only_editions"], len(rows)-4)
        for cycle in range(3):
            for dst in nodes:
                for src in nodes:
                    if dst != src:
                        result = self.pull(dst, src, audit=True)
                        self.assertEqual(result["conflicts"], 0)
                        if cycle:
                            self.assertEqual(result["received"], 0)
                dst.scan_page(True)
        for node in nodes:
            self.assertEqual(node.meta()[1], 19)
            self.assertEqual(node.manifest(), nodes[0].manifest())
            self.assertEqual(node.api.imports, 0)
        nodes[0].api.rows.clear()
        nodes[0].scan_page(True)
        self.assertEqual(nodes[0].manifest(), {})
        self.assertEqual(self.pull(nodes[0], nodes[1], audit=True)["received"], 0)

    def test_unindexed_id_with_different_body_stays_blocked(self):
        a, b = self.node([crystal(1)]), self.node()
        b.api.rows["c1"] = dict(crystal(1), narrative="local")
        self.assertEqual(self.pull(b, a)["conflicts"], 1)
        self.assertEqual(b.db.execute("SELECT COUNT(*) FROM crystal_conflicts").fetchone()[0], 1)
        self.assertEqual(b.api.imports, 0)

    def test_cutoff_and_incomplete_list(self):
        b = self.node([crystal(1)], start=crystal(1)["createdAt"])
        self.assertEqual(b.meta()[1], 0)
        with patch.object(crystals, "LIMIT", 1), self.assertRaises(Failure):
            b.scan_page(True)
        self.assertTrue(b.scan_page(True))

    def test_mixed_batch(self):
        b = self.node()
        page = dict(crystals=[crystal(1)], memories=[dict(id="m", updatedAt=crystal(1)["createdAt"])])
        self.assertEqual(b.ingest(page, "peer"), (2, 0))
        self.assertEqual(b.ingest(page, "peer"), (0, 0))

    def test_no_remote_import(self):
        with self.assertRaises(Failure):
            transport.request("https://host.test.ts.net", "import", {})
