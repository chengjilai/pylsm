"""test_lsm_tree.py — unittest suite for the LSM tree demo.

put/get/delete round-trip through the memtable, WAL, and flushed
SSTables; overwrites win; deletes hide older values; scan returns
sorted keys in range; reopening from disk restores the data.
"""

import tempfile
import unittest

import pylsm.lsm as lsm

from pylsm.lsm import LSMTree

lsm.LSMTree = LSMTree


class TestLSMTree(unittest.TestCase):
    def test_put_get(self):
        with tempfile.TemporaryDirectory() as d:
            t = lsm.LSMTree(d)
            t.put("a", "1")
            t.put("b", "2")
            self.assertEqual(t.get("a")[1], "1")
            self.assertEqual(t.get("b")[1], "2")
            self.assertEqual(t.get("zz")[0], "missing")

    def test_overwrite_and_delete(self):
        with tempfile.TemporaryDirectory() as d:
            t = lsm.LSMTree(d)
            t.put("a", "1")
            t.put("a", "2")
            self.assertEqual(t.get("a")[1], "2")
            t.delete("a")
            self.assertEqual(t.get("a")[0], "tombstone")
            self.assertIsNone(t.get("a")[1])

    def test_flush_and_get(self):
        with tempfile.TemporaryDirectory() as d:
            t = lsm.LSMTree(d, memtable_capacity=3)
            for i in range(10):
                t.put(f"k{i}", str(i))
            # the memtable flushed at least once: SSTables exist
            self.assertGreater(len(t.levels[0]), 0)
            self.assertEqual(t.get("k7")[1], "7")

    def test_scan(self):
        with tempfile.TemporaryDirectory() as d:
            t = lsm.LSMTree(d)
            for i in range(20):
                t.put(f"k{i:02d}", str(i))
            items = t.scan(start="k05", end="k09")
            keys = [k for k, _ in items]
            self.assertEqual(keys, ["k05", "k06", "k07", "k08", "k09"])

    def test_reopen(self):
        with tempfile.TemporaryDirectory() as d:
            t = lsm.LSMTree(d)
            for i in range(8):
                t.put(f"k{i}", str(i))
            t.close()
            t2 = lsm.LSMTree(d)
            self.assertEqual(t2.get("k3")[1], "3")


class TestDemo(unittest.TestCase):
    def test_main_runs(self):
        import contextlib
        import io
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            lsm.main([])
        self.assertIn("sstable", buf.getvalue().lower())


if __name__ == "__main__":
    unittest.main()