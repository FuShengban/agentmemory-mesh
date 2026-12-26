import copy
import json
from pathlib import Path
import tempfile
import unittest
import http.client
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from urllib.parse import parse_qs,urlsplit

from unittest.mock import patch
from meshlib import adapter,daemon,journal,journal_service,lifecycle,replica,state,transport
import upgrade_history as upgrade
from meshlib.transport import Failure,LOCAL


def at(i):
    return f"2021-01-01T00:00:{i:02d}.000Z"


def memory(i=1,t=1,**kwargs):
    return dict(id=f"mem_{i}",updatedAt=at(t),content=f"note {i}",**kwargs)


def lesson(i=1,t=1,**kwargs):
    return dict(id=f"les_{i}",updatedAt=at(t),createdAt=at(1),content=f"经验 {i}",
                confidence=.7,reinforcements=t,project="p",sourceIds=["a"],**kwargs)


class Native:
    def __init__(self):
        self.mem={}
        self.les={}
        self.events=[]
        self.writes=[]
        self.lose=False

    def __call__(self,host,route,body=None):
        assert host==LOCAL
        if route=="health":
            return {"version":"0.9.40"}
        query=parse_qs(urlsplit(route).query)
        if route.startswith("export?collections="):
            size=int(query["collectionLimit"][0])
            start=int(query["collectionOffset"][0])
            values=list(self.les.values())
            return dict(version="0.9.40",lessons=values[start:start+size],
                        collectionPagination=dict(offset=start,totals=dict(lessons=len(values)),
                                                  hasMore=start+size<len(values)))
        if route.startswith("export?"):
            return {**dict.fromkeys(adapter.SCOPES,[]),"memories":list(self.mem.values())}
        if route.startswith("crystals?"):
            return dict(success=True,crystals=[])
        if route.startswith("lessons?"):
            return dict(success=True,lessons=[r for r in self.les.values() if not r.get("deleted")])
        if route.startswith("audit?"):
            return dict(success=True,entries=self.events)
        if route.startswith("memories/"):
            ident=route.split("/")[1]
            if ident not in self.mem:
                raise Failure("HTTP 404")
            return dict(memory=self.mem[ident])
        if route=="lessons/get":
            v=self.les.get(body["lessonId"])
            if not v or v.get("deleted") or v["project"]!=body["project"]:
                raise Failure("HTTP 404")
            return dict(lesson=v)
        if route=="receive":
            for r in body["memories"]:
                self.writes.append(r["id"])
                self.mem[r["id"]]=r
            return dict(success=True,accepted=len(body["memories"]))
        if route=="import":
            for r in body["exportData"]["lessons"]:
                if body["strategy"]=="skip" and r["id"] in self.les:
                    continue
                self.writes.append(r["id"])
                self.les[r["id"]]=r
            return dict(success=True,strategy=body["strategy"])
        if route=="forget":
            self.mem.pop(body["memoryId"])
        elif route=="lessons/delete":
            self.les.pop(body["lessonId"])
        else:
            raise AssertionError(route)
        self.writes.append(route)
        if self.lose:
            raise TimeoutError()
        return dict(success=True)


class Suite(unittest.TestCase):
    def node(self,mem=(),les=(),path=":memory:"):
        api=Native()
        api.mem={r["id"]:copy.deepcopy(r) for r in mem}
        api.les={r["id"]:copy.deepcopy(r) for r in les}
        j=journal.Journal(path,api,history=True)
        self.addCleanup(j.close)
        j.scan_page()
        return j

    def pull(self,dst,src,audit=False):
        return replica.pull(dst,src.meta()[0],lambda m:replica.serve(src,m),audit=audit)

    def test_four_peers_full_history_lessons_replay(self):
        nodes=[self.node([memory(i)],[lesson(i)]) for i in range(4)]
        for cycle in range(3):
            for a in nodes:
                for b in nodes:
                    if a!=b:
                        r=self.pull(a,b,True)
                        if cycle:
                            self.assertEqual(r["received"],0)
        for node in nodes:
            self.assertEqual(node.manifest(),nodes[0].manifest())
            self.assertEqual(len(node.api.les),4)
            self.assertEqual(len(node.api.writes),6)
        nodes[0].api.les["les_1"]=lesson(1,2)
        nodes[0].scan_page()
        for node in nodes[1:]:
            self.pull(node,nodes[0])
            self.assertEqual(node.api.les["les_1"],lesson(1,2))

    def test_different_protocol_rejected(self):
        a=self.node()
        old=journal.Journal(":memory:",Native())
        self.addCleanup(old.close)
        with self.assertRaises(Failure):
            self.pull(old,a)

    def test_local_disappearance_without_audit_never_propagates(self):
        a,b=self.node([memory()]),self.node([memory()])
        a.api.mem.clear()
        a.scan_page(True)
        lifecycle.confirm(a)
        self.pull(b,a)
        self.pull(a,b)
        self.assertTrue(b.api.mem)
        self.assertFalse(a.api.mem)

    def test_confirmed_forget_and_lesson_deletion(self):
        a,b,c=[self.node([memory()],[lesson()]) for _ in range(3)]
        a.api.mem.clear()
        a.api.les["les_1"]=dict(lesson(),deleted=True,updatedAt=at(2))
        a.scan_page(True)
        a.api.events=[dict(operation="forget",functionId="mem::forget",targetIds=["mem_1"],
                          details=dict(memoriesDeleted=1,failed=0),timestamp=at(3)),
                      dict(operation="lesson_delete",functionId="mem::lesson-delete",
                           targetIds=["les_1"],timestamp=at(3))]
        lifecycle.confirm(a)
        self.pull(b,a)
        b.scan_page(True)
        self.pull(b,c)
        self.pull(c,b)
        self.assertEqual(b.manifest(),a.manifest())
        for j in (b,c):
            self.assertFalse(j.api.mem or j.api.les)
            self.assertEqual(sorted(j.api.writes),["forget","lessons/delete"])
            self.assertEqual(j.db.execute("SELECT COUNT(*) FROM trash").fetchone()[0],2)

    def test_delete_lost_reply_retry(self):
        a,b=self.node([memory()]),self.node([memory()])
        a.api.mem.clear()
        a.ingest({"tombstones":[lifecycle.marker("memories",memory(),at(2))]})
        b.api.lose=True
        with self.assertRaises(TimeoutError):
            self.pull(b,a)
        self.assertIsNone(b.offset(a.meta()[0]))
        lifecycle.maintenance(b)
        self.pull(b,a)
        self.assertEqual(b.manifest(),a.manifest())
        self.assertEqual(b.api.writes,["forget"])

    def test_expiry_keeps_marker_and_purges_body(self):
        a,b=self.node([memory()]),self.node([memory()])
        a.api.mem.clear()
        a.ingest({"tombstones":[lifecycle.marker("memories",memory(),at(2))]})
        self.pull(b,a)
        with b.db:
            b.db.execute("UPDATE trash SET at=0")
        lifecycle.maintenance(b)
        self.assertEqual(b.db.execute("SELECT count(*) FROM trash").fetchone()[0],0)
        self.assertEqual(b.db.execute("SELECT scope FROM current_rows").fetchone()[0],"tombstones")
        self.pull(b,self.node([memory()]))
        self.assertFalse(b.api.mem)

    def test_delete_does_not_erase_edited_lesson(self):
        a,b=self.node(les=[lesson()]),self.node(les=[lesson(1,4)])
        a.api.les.clear()
        a.ingest({"tombstones":[lifecycle.marker("lessons",lesson(),at(6))]})
        self.assertEqual(self.pull(b,a)["conflicts"],1)
        self.assertEqual(b.api.les["les_1"],lesson(1,4))
        self.assertFalse(b.api.writes)

    def test_delete_not_replayed_after_failed_native_read(self):
        a,b=self.node([memory()]),self.node([memory()])
        a.api.mem.clear()
        a.ingest({"tombstones":[lifecycle.marker("memories",memory(),at(2))]})
        with patch.object(b,"api",side_effect=Failure("HTTP 500")),self.assertRaises(Failure):
            self.pull(b,a)
        self.assertIsNone(b.offset(a.meta()[0]))
        self.assertTrue(b.api.mem)

    def test_full_lesson_pages_shrink_on_oversize(self):
        rows=[lesson(i) for i in range(15)]
        api=Native()
        api.les={r["id"]:r for r in rows}
        def limited(host,route):
            if int(parse_qs(urlsplit(route).query)["collectionLimit"][0])>5:
                raise Failure("HTTP 413")
            return api(host,route)
        self.assertEqual(lifecycle.lessons(limited,True),rows)

    def test_hidden_soft_delete_never_resurrected_by_skip(self):
        a=self.node(les=[lesson()])
        b=self.node(les=[dict(lesson(),deleted=True)])
        self.pull(b,a)
        self.assertTrue(b.api.les["les_1"]["deleted"])
        self.assertFalse(b.api.writes)

    def test_concurrent_edit_and_burst_block(self):
        rows=[memory(i) for i in range(12)]
        a=self.node(rows)
        b=self.node(rows)
        a.api.mem.clear()
        a.ingest({"tombstones":[lifecycle.marker("memories",r,at(2)) for r in rows]})
        b.api.mem["mem_2"]=memory(2,3)
        self.pull(b,a)
        self.assertEqual(b.api.mem["mem_2"],memory(2,3))
        self.assertEqual(len(b.api.writes),8)
        self.assertEqual(b.db.execute("SELECT COUNT(*) FROM review").fetchone()[0],4)

    def test_merge_order_and_ambiguous_retirement(self):
        a=self.node([memory(1,2,isLatest=False),memory(2,3,supersedes=["mem_1"])])
        b=self.node([memory()])
        self.pull(b,a)
        self.assertEqual(b.api.writes,["mem_2","mem_1"])
        self.assertFalse(b.api.mem["mem_1"]["isLatest"])
        c=self.node([memory(1,2,isLatest=False)])
        d=self.node([memory()])
        self.assertEqual(self.pull(d,c)["conflicts"],1)
        self.assertFalse(d.api.writes)

    def test_lesson_concurrent_change(self):
        a,b=self.node(les=[lesson(1,2)]),self.node(les=[lesson()])
        b.api.les["les_1"]=lesson(1,3)
        self.assertEqual(self.pull(b,a)["conflicts"],1)
        self.assertFalse(b.api.writes)

    def test_rolling_upgrade_gate(self):
        j=self.node([memory()])
        peers=["a","b","c"]
        def query(peer,msg):
            if peer=="c" and msg["v"]==replica.WIRE:
                raise Failure("v4 only")
            return dict(msg,epoch=peer,history=4)
        self.assertTrue(journal_service.upgrade_possible(j,peers,query))
        self.assertFalse(journal_service.upgrade_possible(j,peers,lambda p,m:dict(m,epoch=p)))
        def head(peer):
            return dict(epoch=peer,v=4,start=journal.START,head=1)
        self.assertFalse(journal_service.all_ready(j,peers[:2],head))
        self.assertFalse(journal_service.all_ready(j,peers,lambda p:head("same")))
        self.assertTrue(journal_service.all_ready(j,peers,head))
        self.assertTrue(journal_service.all_ready(j,peers,lambda p:self.fail("offline restart blocked")))

    def test_v4_service_against_three_http_peers(self):
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root=Path(tmp)
            token="n"*64
            hosts={f"{i}.test.ts.net":stack.enter_context(journal_service.listener(
                self.node([memory(i)],[lesson(i)]),token,0)) for i in range(3)}
            (root/"journal-peers.json").write_text(json.dumps(["https://"+h for h in hosts]))
            seed=journal.Journal(root/"history.sqlite",Native(),history=True)
            seed.scan_page(True)
            with seed.db:
                seed.db.execute("INSERT INTO history_flags VALUES('prepared','yes')")
            seed.close()
            api=Native()
            finish=threading.Event()
            def stream(host):
                yield b"connected"
                finish.wait(20)
            for obj,key,value in [(state,"ROOT",root),(state,"HOME",root),
                    (daemon,"PID",root/"pid"),(daemon,"STOP",root/"stop"),
                    (transport,"events",stream),(transport,"secret",lambda:"unused"),
                    (transport,"Tailnet",lambda host,**kw:http.client.HTTPConnection(*hosts[host],timeout=4))]:
                stack.enter_context(patch.object(obj,key,value))
            with ThreadPoolExecutor(1) as pool:
                task=pool.submit(journal_service.run,port=0,api=api,token=token,history=True)
                try:
                    end=time.monotonic()+10
                    while len(api.writes)<6 and not task.done() and time.monotonic()<end:
                        time.sleep(.05)
                    self.assertEqual(len(api.les),3)
                    self.assertEqual(len(api.mem),3)
                finally:
                    (root/"stop").touch()
                    finish.set()
                self.assertEqual(task.result(timeout=10),0)
            self.assertFalse((root/"journal.sqlite").exists())

    def test_initial_history_repair_in_large_buckets(self):
        rows=[lesson(i) for i in range(420)]
        a,b=self.node(les=rows),self.node()
        with patch.object(replica,"HISTORY_INDEX_PAGE",2):
            self.assertEqual(self.pull(b,a)["received"],420)
        self.assertEqual(self.pull(b,a,True)["received"],0)
        self.assertEqual(a.manifest(),b.manifest())

    def test_upgrade_readonly_and_old_index_intact(self):
        for route,body in [("forget",{}),("lessons/delete",{}),("import",{}),("receive",{})]:
            with self.assertRaises(Failure):
                upgrade.readonly(LOCAL,route,body)
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root=Path(tmp.name)
        old_path=root/"journal.sqlite"
        old=journal.Journal(old_path,Native(),start=at(3))
        old.hold("memories","mem_10")
        old.close()
        before=old_path.read_bytes()
        candidate=self.node([memory()],[lesson()],path=root/"history.sqlite")
        upgrade.migrate(candidate,old_path)
        self.assertEqual(old_path.read_bytes(),before)
        self.assertEqual(candidate.meta()[1],2)
        self.assertEqual(candidate.db.execute("SELECT count(*) FROM missing").fetchone()[0],1)

    def test_rollback_on_failed_start(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root=Path(tmp.name)
        new=root/"history.sqlite"
        j=self.node([memory()],path=new)
        with j.db:
            j.db.execute("INSERT INTO history_flags VALUES('prepared','1')")
        with patch.multiple(upgrade,NEW=new,ROOT=root,ACTIVE=root/"active",PENDING=root/"pending"), \
                patch.object(upgrade,"restart") as restart, patch.object(upgrade,"stop"), \
                patch.object(upgrade,"report"), patch.object(upgrade,"wait_for",side_effect=Failure("boot")):
            with self.assertRaises(Failure):
                upgrade.switch()
            self.assertEqual(restart.call_count,2)
            self.assertFalse((root/"pending").exists())

    def test_partial_or_repeated_page_rejected(self):
        def broken(host,route):
            return dict(version="0.9.40",lessons=[lesson()],collectionPagination=dict(
                offset=0,totals=dict(lessons=2),hasMore=False))
        with self.assertRaises(Failure):
            lifecycle.lessons(broken,True)

    def test_guard_old_explicit_forget(self):
        a,b=self.node(),self.node([memory()])
        a.api.events=[dict(operation="forget",functionId="mem::forget",targetIds=["mem_1"],
                           details=dict(memoriesDeleted=1,failed=0),timestamp=at(2))]
        lifecycle.guard_history(a)
        self.pull(a,b)
        self.assertFalse(a.api.writes)

    def test_no_delete_on_spurious_notification(self):
        a=self.node([memory()])
        with patch("meshlib.journal.time.time",return_value=100):
            a.hold("memories","mem_1")
        a.api.events=[dict(operation="forget",functionId="mem::forget",targetIds=["mem_1"],
                           details=dict(memoriesDeleted=1,failed=0),timestamp=at(2))]
        lifecycle.confirm(a)
        a.scan_page(True)
        self.assertTrue(a.api.mem)
        self.assertEqual(a.db.execute("SELECT scope FROM current_rows").fetchone()[0],"memories")

    def test_tombstone_survives_reopen_and_does_not_remove_new_edit(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path=Path(tmp.name)/"index.sqlite"
        j=self.node([memory()],path=path)
        j.api.mem.clear()
        j.ingest({"tombstones":[lifecycle.marker("memories",memory(),at(2))]})
        j.close()
        n=self.node(path=path)
        self.pull(n,self.node([memory()]))
        self.assertFalse(n.api.writes)
        self.pull(n,self.node([memory(1,3)]))
        self.assertEqual(n.db.execute("SELECT count(*) FROM review").fetchone()[0],1)
