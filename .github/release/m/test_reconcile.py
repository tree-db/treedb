import copy
import unittest

from issue_state import complete, load, render
from reconcile import Blocked, Pending, RETRY_DELAYS, STALL, new_state, reconcile


TAG = "v1.2.3"


def action(run_id, when, status="in_progress", conclusion=None):
    return {"id": run_id, "run_attempt": 1, "created_at": when, "status": status,
            "conclusion": conclusion, "link": f"https://github.com/tree-db/treedb/actions/runs/{run_id}"}


class Remote:
    def __init__(self):
        self.dispatches = []
        self.published = {}
        self.held = set()
        self.active = {}
        self.cluster_outage = False
        self.engine_waiting = False
        self.lose_response = set()

    def engine(self, tag, previous):
        if self.engine_waiting:
            raise Pending("engine Go proxy lag")
        return {"tag": tag, "sha": "a" * 40}

    def publication(self, name, engine, previous, cluster):
        if name == "cluster" and self.cluster_outage:
            raise Blocked("cluster publication failed")
        return self.published.get(name)

    def hold(self, name):
        return name in self.held

    def run(self, name, tag, run_id, since):
        return self.active.get(name)

    def dispatch(self, name, tag):
        self.dispatches.append((name, tag))
        if name in self.lose_response:
            raise Pending("dispatch response lost")
        return len(self.dispatches)


class ReconcileTest(unittest.TestCase):
    def setUp(self):
        self.remote = Remote()
        self.state = new_state(TAG)
        self.writes = []

    def advance(self, now=100, retry_failed=False):
        reconcile(self.remote, self.state, now, lambda: self.writes.append(copy.deepcopy(self.state)),
                  retry_failed=retry_failed)

    def target(self, name):
        return self.state["targets"][name]

    def publish(self, name, tag="v1.0.0"):
        self.remote.published[name] = {"tag": tag, "sha": "b" * 40}

    def test_mcp_is_never_redispatched_after_cluster_fails(self):
        self.publish("mcp")
        self.remote.cluster_outage = True
        self.advance()
        self.assertEqual([], self.remote.dispatches)
        self.remote.cluster_outage = False
        self.advance(200, retry_failed=True)
        self.assertEqual([("cluster", TAG)], self.remote.dispatches)
        self.assertEqual("published", self.target("mcp")["status"])
        self.assertEqual("waiting", self.target("bench")["status"])

    def test_engine_visibility_gates_all_dispatches_and_then_forks(self):
        self.remote.engine_waiting = True
        self.advance()
        self.assertEqual([], self.remote.dispatches)
        self.assertIn("proxy lag", self.state["engine"]["reason"])
        self.remote.engine_waiting = False
        self.advance()
        self.assertEqual([("cluster", TAG), ("mcp", TAG)], self.remote.dispatches)

    def test_lost_response_recovers_named_run_from_persisted_intent(self):
        self.remote.lose_response.add("cluster")
        self.publish("mcp")
        self.advance()
        saved = next(snapshot for snapshot in self.writes if snapshot["targets"]["cluster"]["status"] == "dispatching")
        self.assertEqual([{"requested_at": 100}], saved["targets"]["cluster"]["attempts"])
        self.state = load(render(saved), TAG)
        self.remote.active["cluster"] = action(41, 101)
        self.advance(1000)
        self.assertEqual([("cluster", TAG)], self.remote.dispatches)
        self.assertEqual(41, self.target("cluster")["attempts"][-1]["run_id"])

    def test_stalled_cluster_keeps_mcp_independent_and_preserves_active_run(self):
        self.advance()
        self.publish("mcp")
        self.remote.active["cluster"] = action(1, 100)
        self.advance(100 + STALL)
        self.assertEqual("stalled", self.target("cluster")["status"])
        self.assertEqual("published", self.target("mcp")["status"])
        self.advance(200 + STALL, retry_failed=True)
        self.assertEqual([("cluster", TAG), ("mcp", TAG)], self.remote.dispatches)
        self.assertFalse(complete(self.state))

    def test_bench_failure_stays_visible_then_manual_retry_skips_healthy_targets(self):
        self.publish("mcp")
        self.publish("cluster")
        self.advance()
        self.remote.active["bench"] = action(1, 100, "completed", "failure")
        self.advance(200)
        self.advance(10000)
        self.assertEqual([("bench", TAG)], self.remote.dispatches)
        self.assertEqual("blocked", self.target("bench")["status"])
        self.assertFalse(complete(self.state))
        self.advance(10100, retry_failed=True)
        self.assertEqual([("bench", TAG)] * 2, self.remote.dispatches)
        self.publish("bench", TAG)
        self.advance(10200)
        self.assertTrue(complete(self.state))

    def test_duplicate_and_out_of_order_events_have_no_publication_side_effects(self):
        self.publish("mcp")
        self.advance()
        self.publish("cluster")
        self.advance(200)
        self.publish("bench", TAG)
        self.advance(300)
        self.advance(301)
        self.assertEqual([("cluster", TAG), ("bench", TAG)], self.remote.dispatches)
        self.assertTrue(complete(self.state))

    def test_retry_budget_and_backoff_for_lost_dispatch(self):
        self.publish("mcp")
        self.remote.lose_response.add("cluster")
        self.advance()
        now = 100
        for index, delay in enumerate(RETRY_DELAYS):
            self.advance(now + delay - 1)
            self.assertEqual(index + 1, len(self.remote.dispatches))
            now += delay
            self.advance(now)
        self.assertEqual([("cluster", TAG)] * 3, self.remote.dispatches)
        self.assertEqual("blocked", self.target("cluster")["status"])

    def test_held_targets_observe_manual_publication_without_dispatch(self):
        self.remote.held.update(("mcp", "cluster"))
        self.advance()
        self.assertEqual("held", self.target("mcp")["status"])
        self.assertEqual([], self.remote.dispatches)
        self.publish("mcp")
        self.advance()
        self.assertEqual("published", self.target("mcp")["status"])
        self.assertEqual([], self.remote.dispatches)

    def test_previously_published_target_never_redispatches_after_asset_disappears(self):
        self.publish("mcp")
        self.advance()
        del self.remote.published["mcp"]
        self.advance(200, retry_failed=True)
        self.assertEqual([("cluster", TAG)], self.remote.dispatches)
        self.assertEqual("blocked", self.target("mcp")["status"])
        self.assertEqual("v1.0.0", self.target("mcp")["publication"]["tag"])


if __name__ == "__main__":
    unittest.main()
