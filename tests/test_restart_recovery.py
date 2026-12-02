import sys
import tempfile
import unittest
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
        self.saved = (middleware.NODE_ID, middleware.replicated_registry,
                      dict(middleware.worker_registry))
        middleware.NODE_ID = NODE
        middleware.worker_registry.clear()
        self.client = middleware.app.test_client()

    def tearDown(self):
        middleware.NODE_ID, middleware.replicated_registry, wr = self.saved
        middleware.worker_registry.clear()
        middleware.worker_registry.update(wr)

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


if __name__ == "__main__":
    unittest.main()
