import unittest
from unittest.mock import patch
import shadow
from meshlib import adapter, transport


class ShadowTests(unittest.TestCase):
    def test_sample_has_no_native_writes_or_payloads(self):
        calls = []
        def get(host, route):
            self.assertTrue(route.startswith("export?"))
            calls.append(host)
            page = {s: [] for s in adapter.SCOPES}
            page["memories"].append(dict(id=host,updatedAt="2025-01-01T00:00:00Z",text="private-body"))
            return page
        with patch.object(transport, "request", side_effect=AssertionError):
            result = shadow.sample(["a","b","c"],get)
        self.assertEqual(len(calls),4)
        self.assertNotIn("private-body",str(result))
        self.assertEqual(result["trial"]["simulated_writes"],12)
        self.assertEqual(result["trial"]["repeat_writes"],0)

    def test_guard(self):
        with self.assertRaises(ValueError):
            shadow.export_only(transport.LOCAL,"receive")
        with patch.object(shadow.state,"discover",return_value={"a":1,"b":1,"c":1}):
            with self.assertRaises(ValueError):
                shadow.validate("unexpected")

    def test_unadjusted_progress(self):
        peers = {f"https://{n}.test.ts.net":("2026-12-26T09:00:00Z",None,None) for n in "abc"}
        with patch.object(shadow.state,"discover",return_value=peers):
            self.assertEqual(shadow.validate(shadow.conflict.digest(sorted(peers))),peers)

    def test_sources(self):
        def edge(ids):
            return dict(id="secret",createdAt="test",sourceObservationIds=ids)
        samples = {"a":[{"graphEdges":[edge(["x"]),edge(["x","y"]),edge(["z"])]}]}
        self.assertEqual(shadow.edge_counts(samples),{"strict_extension":1,"disjoint":2})
