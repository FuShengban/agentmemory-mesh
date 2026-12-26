import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch
import preflight as p


class Tests(unittest.TestCase):
    def test_port_isolation(self):
        self.assertTrue(p.routes({"AllowFunnel":{"n:443":True}, "TCP":{"443":{}}}))
        for config in [{"AllowFunnel":{"n:9443":True}}, {"Web":{"n:9443":{}}},
                       {"TCP":{"9443":{}}}, {"Web":{"n:443":{"Proxy":"http://127.0.0.1:43119"}}}]:
            with self.assertRaises(p.transport.Failure):
                p.routes(config)

    def test_same_roster_four_views(self):
        names = list("abcd")
        hosts = [n + ".test.ts.net" for n in names]
        groups = set()
        for own in hosts:
            others = {h:dict(DNSName=h,Online=True,TailscaleIPs=["100.64.1.1"]) for h in hosts if h!=own}
            status = dict(BackendState="Running",Self=dict(DNSName=own),Peer=others)
            urls = ["https://" + h for h in others]
            with patch.object(p.transport, "address",return_value="100.64.1.1"):
                node, peers, fingerprint = p.roster(status,urls,names)
                groups.add(fingerprint)
                self.assertEqual(len(peers),3)
                with self.assertRaises(p.transport.Failure):
                    p.roster(status,urls[:-1],names)
                next(iter(others.values()))["Online"] = False
                with self.assertRaises(p.transport.Failure):
                    p.roster(status,urls,names)
        self.assertEqual(len(groups),1)

    def test_stage_is_inert(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            dest = p.stage(root,"rev",["peer"])
            self.assertEqual(dest,p.stage(root,"rev",["peer"]))
            self.assertFalse((root/"journal-peers.json").exists())
            with self.assertRaises(p.transport.Failure):
                p.stage(root,"rev",["other"])
