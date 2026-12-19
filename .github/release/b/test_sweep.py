import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from sweep import CERT_PACKAGE, CERT_TEST, ROLLUPS, identity, observe, split, validate


class Sweep(unittest.TestCase):
    def setUp(self):
        self.names = [
            "treedb.dev",
            "treedb.dev/engine/caching",
            CERT_PACKAGE,
            "treedb.dev/collections",
        ]
        self.parts = [
            {
                "identity": identity(),
                "packages": {p: 2 for p in part},
                "passed": [CERT_TEST] if CERT_PACKAGE in part else list(ROLLUPS),
            }
            for part in split(self.names, 2)
        ]

    def test_missing_certificate(self):
        self.parts[0]["passed"] = []
        with self.assertRaisesRegex(ValueError, "certificate"):
            validate(self.names, self.parts, "linux")

    @patch("sweep.subprocess.Popen")
    def test_certificate_owns_runner_and_both_groups_must_pass(self, popen):
        def process(pkg, action, test=None):
            mock = MagicMock()
            proc = mock.__enter__.return_value
            rows = [{"Action": action, "Package": pkg, "Test": test}] if test else []
            rows.append({"Action": "pass" if test else action, "Package": pkg})
            proc.stdout = [(json.dumps(r) + "\n").encode() for r in rows]
            proc.wait.return_value = int(action == "fail")
            return mock

        for cert, other in (("skip", "pass"), ("fail", "pass"), ("pass", "fail"), ("pass", "pass")):
            with self.subTest(cert=cert, other=other), tempfile.TemporaryDirectory() as directory:
                out = Path(directory) / "part.json"
                popen.reset_mock()
                popen.side_effect = [
                    process(CERT_PACKAGE, cert, "TestRunSmokeFullScenario"),
                    process("treedb.dev", other),
                ]
                if cert == other == "pass":
                    observe(["treedb.dev", CERT_PACKAGE], out)
                    report = json.loads(out.read_text())
                    self.assertEqual(report["passed"], [CERT_TEST])
                    self.assertEqual(report["packages"], {CERT_PACKAGE: 1, "treedb.dev": 0})
                else:
                    with self.assertRaises(ValueError):
                        observe(["treedb.dev", CERT_PACKAGE], out)
                    self.assertFalse(out.exists())
                self.assertEqual([c.args[0][6:] for c in popen.call_args_list],
                                 [[CERT_PACKAGE], ["treedb.dev"]])
                self.assertEqual(len(out.with_suffix(".jsonl").read_text().splitlines()), 3)

    def test_missing(self):
        self.parts[1]["packages"].pop(self.names[1])
        with self.assertRaises(ValueError):
            validate(self.names, self.parts, "windows")

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            validate(self.names, self.parts + self.parts, "linux")

    def test_windows(self):
        validate(self.names, self.parts, "windows")
        self.parts[1]["passed"] = []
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
        self.parts[0]["passed"].extend(ROLLUPS)
        self.parts[1]["passed"] = []
        with self.assertRaisesRegex(ValueError, "outside"):
            validate(self.names, self.parts, "windows")

    def test_certificate_wrong_shard(self):
        self.parts[1]["passed"].append(CERT_TEST)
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
