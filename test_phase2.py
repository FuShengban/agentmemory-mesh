import http.client
import unittest
from contextlib import closing
from unittest.mock import patch
import phase2 as lab


class Tests(unittest.TestCase):
    def test_probe(self):
        token = "A"*64
        with closing(lab.source("fixture")) as db, lab.svc.listener(db, token, 0) as addr:
            connect = lambda: http.client.HTTPConnection(*addr,timeout=5)
            self.assertTrue(lab.probe("fixture",token,connect).startswith("PASS"))
            with self.assertRaises(lab.transport.Failure):
                lab.probe("unexpected",token,connect)

    def test_public_rejected(self):
        with patch.object(lab,"ts",return_value='{"AllowFunnel":{"node:9443":true}}'):
            with self.assertRaises(lab.transport.Failure):
                lab.private_route()
