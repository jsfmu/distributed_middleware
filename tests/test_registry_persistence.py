import copy
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "middleware"))

from persistence import PersistentRegistryStore
from registry import VersionedWorkerRegistry


class TestRegistryPersistence(unittest.TestCase):

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)

        self.store = PersistentRegistryStore(
            Path(self.tempdir.name) / "middleware-1.db",
            "middleware-1"
        )

    @staticmethod
    def worker(worker_id="worker-1"):
        return {
            "worker_id": worker_id,
            "host": "127.0.0.1",
            "port": 9101,
            "models": ["model-a"],
            "status": "healthy",
            "active_requests": 0,
            "capacity": 4
        }

    def make_registry(self):
        registry = VersionedWorkerRegistry("middleware-1")

        registry.sync_local_workers([
            self.worker("worker-1"),
            self.worker("worker-2")
        ])

        registry.sync_local_workers([
            self.worker("worker-2")
        ])

        remote = {
            **self.worker("worker-3"),
            "owner": "middleware-2",
            "version": 7,
            "deleted": False
        }

        registry.apply_remote(remote)
        return registry

    def restore_registry(self):
        original = self.make_registry()
        self.store.save_snapshot(
            original.export_persistent_state()
        )

        restored = VersionedWorkerRegistry("middleware-1")
        restored.restore_persistent_state(
            self.store.load_snapshot()
        )

        return original, restored

    def test_database_round_trip(self):
        original, restored = self.restore_registry()

        self.assertEqual(
            restored.export_persistent_state(),
            original.export_persistent_state()
        )

    def test_local_workers_pending_after_restore(self):
        _, restored = self.restore_registry()

        self.assertEqual(
            restored.replication_snapshot()["local_count"],
            0
        )

        self.assertEqual(
            len(restored.pending_local_recovery()),
            1
        )

    def test_empty_sync_does_not_delete_pending_workers(self):
        _, restored = self.restore_registry()

        before = restored.export_persistent_state()
        restored.sync_local_workers([])

        self.assertEqual(
            restored.export_persistent_state(),
            before
        )

    def test_reregistration_increments_version(self):
        _, restored = self.restore_registry()

        old_version = (
            restored.pending_local_recovery()[0]["version"]
        )

        restored.sync_local_workers([
            self.worker("worker-2")
        ])

        self.assertGreater(
            restored.get_local("worker-2")["version"],
            old_version
        )

        self.assertEqual(
            restored.pending_local_recovery(),
            []
        )

    def test_tombstone_version_survives_restart(self):
        _, restored = self.restore_registry()

        tombstone = next(
            record
            for record in restored.export_persistent_state()["tombstones"]
            if record["worker_id"] == "worker-1"
        )

        restored.sync_local_workers([
            self.worker("worker-1")
        ])

        self.assertGreater(
            restored.get_local("worker-1")["version"],
            tombstone["version"]
        )

    def test_remote_requires_fresh_update(self):
        _, restored = self.restore_registry()

        self.assertEqual(
            restored.replication_snapshot()["fresh_remote_count"],
            0
        )

        remote = restored.export_persistent_state()[
            "remote_workers"
        ][0]

        self.assertEqual(
            restored.apply_remote(remote),
            "duplicate"
        )

        self.assertEqual(
            restored.replication_snapshot()["fresh_remote_count"],
            0
        )

        newer = copy.deepcopy(remote)
        newer["version"] += 1

        self.assertEqual(
            restored.apply_remote(newer),
            "updated"
        )

        self.assertEqual(
            restored.replication_snapshot()["fresh_remote_count"],
            1
        )

    def test_unverified_workers_not_gossiped(self):
        _, restored = self.restore_registry()

        records = restored.export_gossip_records()

        self.assertTrue(
            all(record["deleted"] for record in records)
        )

    def test_wrong_node_rejected(self):
        original = self.make_registry()
        state = original.export_persistent_state()

        other = VersionedWorkerRegistry("middleware-2")

        with self.assertRaises(ValueError):
            other.restore_persistent_state(state)

    def test_invalid_version_rejected(self):
        original = self.make_registry()
        state = original.export_persistent_state()

        state["last_local_versions"]["worker-2"] = -1

        restored = VersionedWorkerRegistry("middleware-1")

        with self.assertRaises(ValueError):
            restored.restore_persistent_state(state)

        self.assertEqual(
            restored.export_persistent_state()["local_workers"],
            []
        )

    def test_export_is_defensive_copy(self):
        registry = self.make_registry()

        exported = registry.export_persistent_state()
        exported["local_workers"].clear()

        self.assertEqual(
            len(registry.export_persistent_state()["local_workers"]),
            1
        )


if __name__ == "__main__":
    unittest.main()