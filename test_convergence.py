import json
import unittest
from unittest.mock import patch

from meshlib import conflict, journal, journal_service, replica


T = "2026-12-20T00:00:00Z"


def edge(ids):
    return dict(id="edge", sourceNodeId="a", targetNodeId="b", type="link",
                createdAt=T, sourceObservationIds=ids)


class Convergence(unittest.TestCase):
    def node(self, history=True):
        store = journal.Journal(":memory:", self.fail, history=history)
        self.addCleanup(store.close)
        return store

    def test_four_peers(self):
        nodes = [self.node() for _ in range(4)]
        for i, node in enumerate(nodes):
            node.ingest({"graphEdges": [edge([str(i)])],
                         "semantic": [dict(id="s", updatedAt=T, fact="unchanged",
                                           lastDecayedAt=T.replace("20T", f"2{i}T"), strength=.9-i/10)]})
            with node.db:
                node.db.execute("UPDATE journal_meta SET scanned=?", (T,))
        for _ in range(2):
            for i, node in enumerate(nodes):
                for j, other in enumerate(nodes):
                    if i != j:
                        replica.pull(node, str(j), lambda m: replica.serve(other, m))
        self.assertEqual(len({conflict.digest(n.manifest()) for n in nodes}), 1)
        for n in nodes:
            rows = dict((s, json.loads(b)) for s,b in n.db.execute("SELECT scope,body FROM current_rows"))
            self.assertEqual(rows["graphEdges"]["sourceObservationIds"], list("0123"))
            self.assertAlmostEqual(rows["semantic"]["strength"], .6)
            self.assertEqual(n.reconcile(), 0)

    def test_full_window_and_restart(self):
        n = self.node()
        a, b = [edge([prefix+str(i) for i in range(32)]) for prefix in "ab"]
        n.ingest({"graphEdges": [a]})
        with patch.object(n, "_resolve", return_value=False):
            n.ingest({"graphEdges": [b]})
        self.assertEqual(n.reconcile(), 1)
        head = n.meta()[1]
        self.assertEqual(n.reconcile(), 0)
        for row in (a, b):
            n.ingest({"graphEdges": [row]})
        self.assertEqual(head, n.meta()[1])
        raw = n.db.execute("SELECT body FROM current_rows UNION ALL SELECT body FROM reconciled")
        self.assertCountEqual([json.loads(r[0]) for r in raw], [a,b])

    def test_memory_redaction(self):
        safe = dict(id="m", updatedAt=T, content="before [REDACTED_SECRET] after")
        old = dict(safe, content="before example:<key> after")
        for a, b in ((old,safe),(safe,old)):
            n = self.node()
            n.ingest({"memories":[a]})
            n.ingest({"memories":[b]})
            self.assertEqual(json.loads(n.db.execute("SELECT body FROM current_rows").fetchone()[0]),safe)
            self.assertEqual(n.db.execute("SELECT body FROM reconciled").fetchone(), (None,))
        self.assertIsNone(conflict.decide("memories", [safe,dict(old,content="before actual opinion after")]))

    def test_crystal_requires_compatible_prefix(self):
        a = dict(id="c", sourceActionIds=["x"], narrative="fixed", lessons=["one"],
                 createdAt=T, filesAffected=[], keyOutcomes=[])
        b = dict(a, lessons=["one","two"])
        self.assertEqual(conflict.decide("crystals", [a,b]), b)
        for c in [dict(b, narrative="different"),dict(b, lessons=["two"]),dict(b,project="other")]:
            self.assertIsNone(conflict.decide("crystals", [a,c]))

    def test_uncertain_or_legacy_stays_unresolved(self):
        a=dict(id="s",updatedAt=T,strength=.9,fact="same")
        b=dict(a,strength=.8,lastDecayedAt=T)
        for other in [dict(b,fact="changed"),dict(b,lastDecayedAt="bad"),dict(a,strength=.8)]:
            self.assertIsNone(conflict.decide("semantic",[a,other]))
        n=self.node(False)
        n.ingest({"semantic":[a]})
        self.assertEqual(n.ingest({"semantic":[b]}), (0,1))
        self.assertEqual(n.reconcile(),0)

    def test_comparison_checks_epoch(self):
        with patch.object(journal_service, "rpc", side_effect=[dict(epoch="a"),dict(epoch="b")]):
            with self.assertRaises(journal_service.Failure):
                journal_service.acceptance(None, "unused")

    def test_pending_deletion_blocks_automatic_replay(self):
        n = self.node()
        row = dict(id="m", updatedAt=T, content="before example:<key> after")
        n.ingest({"memories":[row]})
        key = journal.describe("memories", row)[0]
        n.db.execute("INSERT INTO pending_delete VALUES(?,?)", (key, journal.encode(row)))
        other = dict(row, content="before [REDACTED_SECRET] after")
        self.assertEqual(n.ingest({"memories":[other]}), (0,1))
        self.assertEqual(conflict.summary(n.db), ({},{"memories":1}))
        self.assertEqual(n.reconcile(), 0)

    def test_native_scan_does_not_publish_again(self):
        n = self.node()
        a,b = edge(["one"]),edge(["two"])
        n.ingest({"graphEdges":[a]})
        n.ingest({"graphEdges":[b]}, "remote")
        head = n.meta()[1]
        n.ingest({"graphEdges":[a]})
        self.assertEqual(n.meta()[1], head)
        self.assertEqual(json.loads(n.db.execute("SELECT body FROM native_edges").fetchone()[0]), a)
