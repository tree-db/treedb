import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from sweep import ROLLUPS, identity, observe, split, validate


class Sweep(unittest.TestCase):
    def setUp(self):
        self.names = [
            "treedb.dev",
            "treedb.dev/engine/caching",
            "treedb.dev/collections",
        ]
        self.parts = [
            {
                "identity": identity(),
                "packages": {p: 2 for p in part},
                "passed": list(ROLLUPS) if self.names[-1] in part else [],
            }
            for part in split(self.names, 2)
        ]

    def test_missing(self):
        self.parts[1]["packages"].pop(self.names[1])
        with self.assertRaises(ValueError):
            validate(self.names, self.parts, "windows")

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            validate(self.names, self.parts + self.parts, "linux")

    def test_windows(self):
        validate(self.names, self.parts, "windows")
        for part in self.parts:
            part["passed"] = []
        with self.assertRaises(ValueError):
            validate(self.names, self.parts, "windows")

    def test_no_root(self):
        with self.assertRaises(ValueError):
            split(self.names[1:], 2)

    def test_empty(self):
        for part in self.parts:
            part["packages"] = dict.fromkeys(part["packages"], 0)
        with self.assertRaises(ValueError):
            validate(self.names, self.parts, "linux")

    def test_wrong_shard(self):
        self.parts[1]["passed"] = self.parts[0]["passed"]
        self.parts[0]["passed"] = []
        with self.assertRaises(ValueError):
            validate(self.names, self.parts, "windows")

    def test_no_negative_counts(self):
        self.parts[1]["packages"][self.names[1]] = -1
        with self.assertRaises(ValueError):
            validate(self.names, self.parts, "linux")

    @patch("sweep.subprocess.Popen")
    def test_compiler_output(self, popen):
        proc = popen.return_value.__enter__.return_value
        proc.stdout = [
            b'{"Action":"build-output","Output":"file.go:3: undefined"}',
            b'{"Action":"output","Output":" [build failed]"}',
            b'{"Action":"fail","Package":"treedb.dev"}',
        ]
        proc.wait.return_value = 1
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "part-0.json"
            with self.assertRaises(ValueError):
                observe(["treedb.dev"], out)
            self.assertFalse(out.exists())
            self.assertEqual(out.with_suffix(".jsonl").read_bytes(), b"".join(proc.stdout))
            self.assertEqual(out.with_suffix(".log").read_text(),
                             "file.go:3: undefined [build failed]")

    def test_stale_attempt(self):
        self.parts[0]["identity"] = ["replay", "0", "other"]
        with self.assertRaisesRegex(ValueError, "stale shard"):
            validate(self.names, self.parts, "linux")
