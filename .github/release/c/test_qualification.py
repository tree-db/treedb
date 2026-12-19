import io
import json
import unittest

from qualification import REQUIRED_CHILDREN, assess, partition


def events(package, *outcomes):
    stream = io.StringIO()
    for action, detail in outcomes:
        event = {"Package": package, "Action": action}
        if action == "output":
            event["Output"] = detail
        elif detail:
            event["Test"] = detail
        stream.write(json.dumps(event) + "\n")
    stream.seek(0)
    return stream


class EventGateTests(unittest.TestCase):
    def test_stress_disabled_even_with_successful_package(self):
        package = "treedb.dev/internal/storagefuzz"
        name = "TestStorageRaceStress"
        stream = events(package, ("skip", name), ("pass", None))
        result = assess(stream, [package], [(package, name)])
        self.assertIn(f"{package}/{name}: skip", result["errors"])
        self.assertEqual(result["skips"], {package: [name]})

    def test_skipped_maintenance_witness(self):
        pkg = "treedb.dev/internal/storagefuzz"
        name = "TestStorageMaintenanceStress"
        child = name + "/vacuum_online_catchup_nowal"
        required = [(pkg, name + "/" + case) for case in REQUIRED_CHILDREN.get(name, ())]
        stream = events(pkg, ("skip", child), ("pass", name), ("pass", None))
        self.assertIn(f"{pkg}/{child}: skip", assess(stream, [pkg], required)["errors"])

    def test_all_mvcc_race_witnesses(self):
        for name, count in (("TestStorageMVCCRaceStress", 2), ("TestStorageSQLMVCCRaceStress", 3)):
            children = REQUIRED_CHILDREN.get(name, ())
            self.assertEqual(len(children), count)
            selected = [("pkg", name + "/" + child) for child in children]
            result = assess(events("pkg", ("pass", name), ("pass", None)), ["pkg"], selected)
            self.assertEqual(len(result["errors"]), count)

    def test_descendant_skip_blocks_required_suite(self):
        stream = events("pkg", ("skip", "Suite/new/scenario"), ("pass", "Suite"), ("pass", None))
        result = assess(stream, ["pkg"], [("pkg", "Suite")])
        self.assertIn("pkg/Suite/new/scenario: skip", result["errors"])

    def test_tag_absent_even_with_successful_package(self):
        package = "treedb.dev/engine/mvcc"
        name = "TestCommitAtPrimaryOnlyRetainsActualDataGeneration"
        stream = events(package, ("pass", None))
        result = assess(stream, [package], [(package, name)])
        self.assertIn(f"{package}/{name}: missing", result["errors"])

    def test_present_parent_does_not_cover_missing_subtest(self):
        package = "treedb.dev/internal/storagefuzz"
        name = "TestStorageEncryptionStress"
        stream = events(package, ("pass", name), ("pass", None))
        subtest = name + "/concurrent_race_chaos_stress"
        self.assertIn(f"{package}/{subtest}: missing",
                      assess(stream, [package], [(package, subtest)])["errors"])

    def test_complete_package_inventory_includes_packages_without_tests(self):
        no_tests = events("no-tests", ("output", "? no-tests [no test files]\n"), ("skip", None))
        tested = events("tested", ("pass", "TestReal"), ("pass", None))
        stream = io.StringIO(no_tests.getvalue() + tested.getvalue())
        result = assess(stream, ["no-tests", "tested"], [("tested", "TestReal")])
        self.assertEqual(result["packages"], {"no-tests": 0, "tested": 1})
        self.assertEqual(result["errors"], [])

    def test_present_tests_without_package_terminal_event_fail(self):
        result = assess(events("pkg", ("pass", "TestReal")), ["pkg"], [("pkg", "TestReal")])
        self.assertIn("pkg: missing package result", result["errors"])

    def test_failed_package_cannot_produce_passing_evidence(self):
        result = assess(events("pkg", ("pass", "TestReal"), ("fail", None)), ["pkg"], [])
        self.assertIn("pkg: fail", result["errors"])

    def test_build_failure_identifies_dependency(self):
        build = [
            {"Action": "build-output", "ImportPath": "dep", "Output": "dep.go:1: build error\n"},
            {"Action": "build-fail", "ImportPath": "dep"},
        ]
        package = events("pkg", ("fail", None))
        stream = io.StringIO("".join(json.dumps(event) + "\n" for event in build) + package.getvalue())
        self.assertEqual(assess(stream, ["pkg"], [])["errors"], ["dep: build failed", "pkg: fail"])

    def test_shard_partition_is_disjoint_and_complete(self):
        packages = ["treedb.dev", "treedb.dev/collections", "treedb.dev/sql", "treedb.dev/engine/db",
                    "treedb.dev/internal/storagefuzz", "treedb.dev/readonly", "treedb.dev/engine/kv"]
        shards = [partition(packages, shard) for shard in range(4)]
        self.assertCountEqual(sum(shards, []), packages)
        self.assertNotEqual(shards, [packages] * 4)
        self.assertEqual(shards, [partition(list(reversed(packages)), shard) for shard in range(4)])


if __name__ == "__main__":
    unittest.main()
