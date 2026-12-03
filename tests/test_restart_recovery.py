import sys
import copy
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "middleware"))

from persistence import PersistentRegistryStore
from registry import VersionedWorkerRegistry
import middleware

NODE = "middleware-1"


def worker(worker_id="worker-1", port=9101, load=0):
    return {
        "worker_id": worker_id,
        "host": "127.0.0.1",
        "port": port,
        "models": ["model-a"],
        "status": "healthy",
        "active_requests": load,
        "capacity": 4,
    }


def remote(worker_id="worker-3", version=7, deleted=False, owner="middleware-2"):
    return {**worker(worker_id, 9103), "owner": owner,
            "version": version, "deleted": deleted}


class RestartHarness(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / f"{NODE}.db"

    def start(self):
        """Simulate a middleware process start: open the DB and restore."""
        store = PersistentRegistryStore(self.db, NODE)
        reg = VersionedWorkerRegistry(NODE, persistence_store=store)
        snap = store.load_snapshot()
        if snap is not None:
            reg.restore_persistent_state(snap)
        return reg

    @staticmethod
    def local_version(reg, worker_id):
        for w in reg.replication_snapshot()["local_workers"]:
            if w["worker_id"] == worker_id:
                return w["version"]
        return None


class TestScenario1MiddlewareRestart(RestartHarness):
    def test_restore_pending_then_reverify(self):
        reg = self.start()
        for load in range(10):                       # each change bumps the version
            reg.sync_local_workers([worker(load=load)])
        before = self.local_version(reg, "worker-1")

        reg = self.start()                            # "restart"
        pending = reg.pending_local_recovery()
        self.assertEqual([w["worker_id"] for w in pending], ["worker-1"])
        self.assertEqual(pending[0]["version"], before)          # version preserved
        self.assertEqual(reg.replication_snapshot()["local_workers"], [])  # not routable

        reg.sync_local_workers([worker()])            # worker re-registers
        self.assertEqual(reg.pending_local_recovery(), [])
        self.assertGreater(self.local_version(reg, "worker-1"), before)  # no reset

    def test_empty_database_recovers_to_empty_state(self):
        reg = self.start()
        self.assertEqual(reg.recovery_status(),
                         {"pending_local": [], "unverified_remote": []})


class TestScenario2StaleState(RestartHarness):
    def test_newer_peer_state_beats_stale_persisted_state(self):
        reg = self.start()
        reg.apply_remote(remote(version=7))

        reg = self.start()
        snap = reg.replication_snapshot()
        self.assertEqual(snap["fresh_remote_workers"], [])  # unverified, not routable
        self.assertEqual(reg.recovery_status()["unverified_remote"],
                         ["middleware-2/worker-3"])

        reg.apply_remote(remote(version=10))           # gossip delivers v10
        reg.apply_remote(remote(version=7))            # late stale replay
        snap = reg.replication_snapshot()
        self.assertEqual(snap["remote_workers"][0]["version"], 10)
        self.assertEqual(len(snap["fresh_remote_workers"]), 1)
        self.assertEqual(reg.recovery_status()["unverified_remote"], [])


class TestScenario3Tombstone(RestartHarness):
    def test_deleted_worker_not_resurrected(self):
        reg = self.start()
        reg.apply_remote(remote(version=5))
        reg.apply_remote(remote(version=6, deleted=True))

        reg = self.start()
        reg.apply_remote(remote(version=5))            # stale live record
        snap = reg.replication_snapshot()
        self.assertEqual([t["version"] for t in snap["tombstones"]], [6])
        self.assertEqual(snap["fresh_remote_workers"], [])


class TestMiddlewareRecovery(RestartHarness):
    """End-to-end through the Flask app, without starting threads."""

    def setUp(self):
        super().setUp()

        self.saved = {
            "node_id": middleware.NODE_ID,
            "registry": middleware.replicated_registry,
            "store": middleware.persistence_store,
            "workers": copy.deepcopy(middleware.worker_registry),
            "recovery": copy.deepcopy(middleware.recovery_state),
        }

        middleware.NODE_ID = NODE
        middleware.worker_registry.clear()
        self.client = middleware.app.test_client()

    def tearDown(self):
        middleware.NODE_ID = self.saved["node_id"]
        middleware.replicated_registry = self.saved["registry"]
        middleware.persistence_store = self.saved["store"]

        middleware.worker_registry.clear()
        middleware.worker_registry.update(self.saved["workers"])

        with middleware.recovery_lock:
            middleware.recovery_state.clear()
            middleware.recovery_state.update(self.saved["recovery"])

    def register(self):
        return self.client.post("/register", json={
            k: worker()[k] for k in ("worker_id", "host", "port", "models")})

    def test_restart_and_reregister_completes_recovery(self):
        middleware.recover_from_disk(self.db)
        self.assertEqual(self.register().status_code, 201)

        middleware.worker_registry.clear()             # process "dies"
        middleware.recover_from_disk(self.db)          # process restarts

        status = self.client.get("/recovery/status").get_json()
        self.assertEqual(status["pending_local"], ["worker-1"])
        self.assertFalse(status["recovery_complete"])

        self.register()
        status = self.client.get("/recovery/status").get_json()
        self.assertTrue(status["recovery_complete"])
        self.assertIn("worker-1", status["reverified_workers"])

    def test_recovery_timeout_does_not_count_as_success(self):
        middleware.recover_from_disk(self.db)
        self.register()
        middleware.worker_registry.clear()
        middleware.recover_from_disk(self.db)

        # worker-1 failed over to another middleware and never comes back
        self.assertFalse(self.client.get("/recovery/status").get_json()["recovery_complete"])
        middleware.recovery_state["restored_at"] -= middleware.replicated_registry.remote_ttl + 1
        status = self.client.get("/recovery/status").get_json()
        self.assertTrue(status["grace_expired"])
        self.assertFalse(status["recovery_complete"])
        self.assertTrue(status["recovery_timed_out"])

    def test_registration_rolls_back_on_persistence_failure(self):
        middleware.recover_from_disk(self.db)

        before = copy.deepcopy(middleware.worker_registry)

        # Simulate a failed SQLite write.
        with patch.object(
            middleware.replicated_registry,
            "sync_local_workers",
            side_effect=middleware.PersistenceError("simulated SQLite failure")
        ):
            response = self.register()

        # Registration must fail without modifying the worker registry.
        self.assertEqual(response.status_code, 503)
        self.assertEqual(middleware.worker_registry, before)
        self.assertEqual(
            middleware.replicated_registry.replication_snapshot()["local_workers"],
            []
        )

    def test_heartbeat_rolls_back_on_persistence_failure(self):
        middleware.recover_from_disk(self.db)

        # Register a worker successfully first.
        self.assertEqual(self.register().status_code, 201)
        before = copy.deepcopy(middleware.worker_registry)

        # Simulate a failed SQLite write during heartbeat processing.
        with patch.object(
            middleware.replicated_registry,
            "sync_local_workers",
            side_effect=middleware.PersistenceError("simulated SQLite failure")
        ):
            response = self.client.post("/heartbeat", json={
                "worker_id": "worker-1",
                "active_requests": 3,
                "capacity": 8,
                "cpu_load_1m": 2.5
            })

        # Heartbeat must fail and preserve the previous worker state.
        self.assertEqual(response.status_code, 503)
        self.assertEqual(middleware.worker_registry, before)


class TestDuplicateAndOwnership(RestartHarness):
    def test_duplicate_registration_keeps_one_record(self):
        reg = self.start()
        reg.sync_local_workers([worker()])
        reg.sync_local_workers([worker(), worker()])   # same ID twice
        ids = [w["worker_id"] for w in reg.replication_snapshot()["local_workers"]]
        self.assertEqual(ids, ["worker-1"])

    def test_peer_cannot_claim_our_worker(self):
        reg = self.start()
        reg.sync_local_workers([worker()])
        reg = self.start()                               # restart
        forged = remote(worker_id="worker-1", version=999, owner=NODE)
        self.assertEqual(reg.apply_remote(forged), "ignored")
        self.assertEqual(reg.replication_snapshot()["remote_workers"], [])

    def test_wrong_node_database_rejected(self):
        self.start().sync_local_workers([worker()])
        with self.assertRaises(ValueError):
            PersistentRegistryStore(self.db, "middleware-2")


class TestRejoinAndPeerDown(RestartHarness):
    def test_rejoin_picks_up_changes_made_while_down(self):
        reg = self.start()
        reg.apply_remote(remote(worker_id="worker-3", version=4))
        reg = self.start()                               # was down
        # While down, worker-3 advanced and worker-4 was added
        reg.apply_remote_batch([remote(worker_id="worker-3", version=9),
                                remote(worker_id="worker-4", version=1)])
        versions = {w["worker_id"]: w["version"]
                    for w in reg.replication_snapshot()["remote_workers"]}
        self.assertEqual(versions, {"worker-3": 9, "worker-4": 1})
        self.assertEqual(reg.recovery_status()["unverified_remote"], [])

    def test_recovery_completes_when_a_peer_never_returns(self):
        reg = self.start()
        reg.apply_remote(remote(owner="middleware-3"))
        reg = self.start()
        # middleware-3 is never heard from again: its record is not routable,
        # but this node keeps serving its own workers
        self.assertEqual(reg.replication_snapshot()["fresh_remote_workers"], [])
        reg.sync_local_workers([worker()])
        self.assertEqual(len(reg.replication_snapshot()["local_workers"]), 1)


if __name__ == "__main__":
    unittest.main()
