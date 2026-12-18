import unittest

from consumer import EXPECTED, check_module, check_origin, check_records


class Consumer(unittest.TestCase):
    def test_corruption(self):
        check_records(EXPECTED)
        for data in [
            EXPECTED[:-1],
            [("YQ==", {"n": True}), EXPECTED[1]],
            [("YQ==", {"n": 1.0}), EXPECTED[1]],
            EXPECTED + EXPECTED,
            [*EXPECTED[:-1], ("Yg==", {"n": 3})],
        ]:
            with self.assertRaises(ValueError):
                check_records(data)

    def test_replacement(self):
        m = {"Path": "treedb.dev", "Version": "v0.1.23", "Sum": "h1:example"}
        check_module(m, "v0.1.23")
        for field in ({"Replace": {}}, {"Version": "v0.1.22"}, {"Sum": ""}):
            with self.assertRaises(ValueError):
                check_module(m | field, "v0.1.23")

    def test_missing_or_moved_origin(self):
        sha = "a" * 40
        check_origin({"Origin": {"Hash": sha}}, sha)
        for module in ({}, {"Origin": {"Hash": "b" * 40}}):
            with self.assertRaises(ValueError):
                check_origin(module, sha)
