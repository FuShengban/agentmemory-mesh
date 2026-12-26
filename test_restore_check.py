from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import restore_check as rc


class DrillTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "state_store.db"
        self.source.mkdir()
        for name in ("actions", "memories", "crystals"):
            (self.source / f"mem%3A{name}.bin").write_bytes(b"sample")

    def test_reject_unexpected_file(self):
        (self.source / "foreign").touch()
        with self.assertRaises(RuntimeError):
            rc.inventory(self.source)

    def test_only_opens_restored_copy(self):
        before = rc.inventory(self.source)
        with patch.object(rc,"isolated") as engine, patch("builtins.print"):
            engine.return_value.__enter__.return_value.return_value = [{"id":"one"}]
            rc.drill(None,None,self.root,self.source)
            self.assertEqual(engine.call_args.args[-1],self.root/"restored")
        self.assertEqual(rc.inventory(self.source),before)

    def test_never_open_unstable_copy(self):
        with patch.object(rc,"isolated") as engine, patch.object(rc,"inventory",
                side_effect=[{}]+[{"x":"wrong"},{}]*4):
            with self.assertRaises(RuntimeError):
                rc.drill(None,None,self.root,self.source)
            engine.assert_not_called()

    def test_missing_records_rejected(self):
        with patch.object(rc,"isolated") as engine:
            engine.return_value.__enter__.return_value.return_value = []
            with self.assertRaises(RuntimeError):
                rc.drill(None,None,self.root,self.source)
