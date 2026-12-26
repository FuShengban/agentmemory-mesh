import http.client
from contextlib import ExitStack
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

import handover as h

TOKEN = "e"*64


class Handover(unittest.TestCase):
    def test_resume_only_before_activation(self):
        with tempfile.TemporaryDirectory() as tmp,patch.object(h,"LIVE",Path(tmp)):
            h.report("held",step="task-setup")
            h.write(h.LIVE/"journal.key",TOKEN)
            h.write(h.LIVE/"journal-peers.json",'["https://a"]')
            self.assertEqual(h.resume_key(["a"]),TOKEN)
            with self.assertRaises(RuntimeError):
                h.resume_key(["different"])
            (h.LIVE/"active").touch()
            with self.assertRaises(RuntimeError):
                h.resume_key(["a"])

    def test_four_private_listeners(self):
        with ExitStack() as stack:
            peers = [h.Exchange([j for j in range(4) if j!=i], TOKEN, "same", h.journal.START)
                     for i in range(4)]
            hosts = [stack.enter_context(h.svc.listener(None,TOKEN,0,staging=x.status)) for x in peers]
            for x in peers:
                x.connect = lambda host: http.client.HTTPConnection(*hosts[host],timeout=3)
                x.phase = 1
            for x in peers:
                x.barrier(1,0)
            peers[2].identity = "other"
            with self.assertRaises(RuntimeError):
                peers[0].barrier(1,0)
            peers[2].identity = "same"
            peers[0].token = "wrong"
            with self.assertRaises(RuntimeError):
                peers[0].barrier(1,0)
            peers[0].token = TOKEN
            with self.assertRaises(h.transport.Failure):
                peers[0].rpc(1,"head")
            with self.assertRaises(RuntimeError):
                peers[0].barrier(3,0)
            for x in peers:
                x.phase = 3
            for x in peers:
                x.barrier(3,0)
            stack.close()
            with self.assertRaises(RuntimeError):
                peers[0].barrier(3,0)

    def test_acceptance_requires_four_fresh_verified_nodes(self):
        with ExitStack() as stack:
            nodes = [stack.enter_context(h.closing(h.phase2.source("same"))) for _ in range(4)]
            hosts = [stack.enter_context(h.svc.listener(node,TOKEN,0)) for node in nodes]
            x = h.Exchange([1,2,3],TOKEN,"group",h.journal.START)
            x.connect = lambda i: http.client.HTTPConnection(*hosts[i or 0],timeout=3)
            self.assertFalse(x.audit())
            for node in nodes:
                for name in "abc":
                    node.status("https://"+name,"seq=130 pending=0 conflicts=0")
            self.assertTrue(x.audit())
            self.assertFalse(x.audit(True))
            for node in nodes:
                node.status("verified",h.conflict.digest(node.manifest()))
            self.assertTrue(x.audit(True))
            nodes[2].status("https://a","seq=129 pending=1 conflicts=0")
            self.assertFalse(x.audit(True))
            nodes[2].status("https://a","seq=130 pending=0 conflicts=0")
            nodes[0].db.execute("UPDATE health SET at=0 WHERE name='verified'")
            self.assertFalse(x.audit(True))
            nodes[3].ingest({"memories":[h.phase2.fixture("new",4)]})
            self.assertFalse(x.audit())

    def test_no_cleanup_on_changed_backup(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(h,"LIVE",Path(tmp)), \
                patch.object(h,"BRIDGE",Path(tmp)), patch.object(h,"retired"):
            backup = Path(tmp)/"rollback"
            backup.mkdir()
            item = backup/"test.bin"
            item.write_bytes(b"a")
            before = h.recovery.inventory(backup)
            item.write_bytes(b"b")
            with self.assertRaises(RuntimeError):
                h.archive_cleanup(backup,before,b"",{},b"")
            self.assertEqual(item.read_bytes(),b"b")

    def test_stop_on_incomplete_rehearsal(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(h.phase2,"ROOT",Path(tmp)):
            (Path(tmp)/"lab.json").write_text('{"results":{},"listener":true}')
            with self.assertRaises(RuntimeError):
                h.stop_lab()
            self.assertFalse((Path(tmp)/"stop").exists())

    def test_graph_readback_and_unindexed_data(self):
        from test_crystals import Native,crystal
        with tempfile.TemporaryDirectory() as tmp, patch.object(h,"LIVE",Path(tmp)):
            app=Native([crystal(1)])
            with h.closing(h.journal.Journal(Path(tmp)/"journal.sqlite",app,scan_crystals=True)) as node:
                node.scan_page()
            with patch.object(h.transport,"request",app):
                self.assertTrue(h.verify_native(h.journal.START))
                app.rows["c2"]=crystal(2)
                self.assertFalse(h.verify_native(h.journal.START))
                app.rows.clear()
                self.assertFalse(h.verify_native(h.journal.START))
