import hashlib
import json
import unittest

from consumer import EXPECTED, check_module, check_origin, check_records, check_stream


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

    def test_export_structure(self):
        def encode(obj):
            return json.dumps(obj).encode() + b"\n"
        header = encode(dict(type="header", collections=["docs"], version=1))
        schema = encode(dict(type="collection", name="docs", meta={"name": "docs"}))
        docs = b"".join(encode(dict(type="doc", collection="docs", id_b64=k, doc=v))
                        for k, v in EXPECTED)
        trailer = encode(dict(type="trailer", documents=2, collections=1,
                              sha256=hashlib.sha256(schema + docs).hexdigest()))
        stream = header + schema + docs + trailer
        self.assertEqual(check_stream(stream), json.dumps({"name": "docs"}))
        changed = schema.replace(b'{"name": "docs"}', b'{"name": "docs", "option": true}')
        updated = encode(dict(type="trailer", documents=2, collections=1,
                              sha256=hashlib.sha256(changed + docs).hexdigest()))
        self.assertNotEqual(check_stream(stream), check_stream(header + changed + docs + updated))
        for bad in (docs + trailer, stream + docs, stream.replace(b"docs", b"other"),
                    stream.replace(b'"n": 2', b'"n":  2')):
            with self.assertRaises(ValueError):
                check_stream(bad)
