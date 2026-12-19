from datetime import datetime, timezone
import unittest
from dispatch import decision, grant, pin


class Dispatch(unittest.TestCase):
    def setUp(self):
        self.head = 'a' * 40
        self.old = 'b' * 40

    def test_wrong_head(self):
        with self.assertRaises(ValueError):
            pin({"head_sha": self.old, "id": 2, "run_attempt": 1}, self.head, 2)

    def test_ambiguous_retry(self):
        for attempt in (0, 2):
            with self.assertRaises(ValueError):
                pin({"head_sha": self.head, "id": 2, "run_attempt": attempt}, self.head, 2)

    def test_conclusions(self):
        for state in ("cancelled", "timed_out", "action_required", "skipped", "failure"):
            self.assertEqual(decision("mcp-engine", state, False), "block")
            self.assertEqual(decision("bench-engine", state, True), "block")
        self.assertEqual(decision("mcp-engine", "failure", True), "hold")
        self.assertEqual(decision("mcp-engine", "success", True), "pass")

    def test_no_blanket_exception(self):
        now = datetime(2026, 12, 2, tzinfo=timezone.utc)
        issue = {"candidate": self.head, "control": self.old, "slot": "mcp-ui",
                 "consumer": "c" * 40, "candidate_run": 14, "control_run": 15,
                 "cause": "dashboard fixture", "approver": "owner",
                 "rationale": "unchanged failure", "expires": "2026-12-03T00:00:00Z",
                 "follow_up": "https://github.com/tree-db/treedb-repo-mcp/issues/12"}
        self.assertTrue(grant(issue, issue, "owner", now))
        for change in ({"control_run": None}, {"candidate": self.old}, {"cause": "different"},
                       {"slot": "mcp-engine"}, {"expires": "2026-12-01T00:00:00Z"}):
            self.assertFalse(grant(issue | change, issue, "owner", now))
        self.assertFalse(grant(issue, issue, "other", now))

    def test_control_cause(self):
        from controls import fingerprint
        a = b"2026-12-01T05:00:01Z ##[error]fixture missing"
        self.assertEqual(fingerprint(a), fingerprint(a.replace(b"01T", b"02T")))
        self.assertNotEqual(fingerprint(a), fingerprint(a.replace(b"missing", b"changed")))
        with self.assertRaises(ValueError):
            fingerprint(b"##[error]Process completed with exit code 1.")

    def test_drift_before_or_after(self):
        from unittest.mock import patch
        from dispatch import freeze
        with patch("dispatch.c.GitHub") as api:
            api.return_value.json.side_effect = [{"sha":self.head}, {"sha":self.old}]
            with self.assertRaisesRegex(ValueError, "cluster main moved"):
                freeze({"engine_sha":self.head, "consumer_shas":{"cluster":self.head}})
