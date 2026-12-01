import copy
import sqlite3
import sys
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "middleware"))

from persistence import PersistentRegistryStore, PersistenceError
from registry import VersionedWorkerRegistry


class CountingStore(PersistentRegistryStore):
    def __init__(self, db_path, node_id):
        super().__init__(db_path, node_id)
        self.saves = 0

    def save_snapshot(self, snapshot):
        super().save_snapshot(snapshot)
        self.saves += 1


class TestRegistryDurability(unittest.TestCase):

    def setUp(self):
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)

        self.db_path = Path(tempdir.name) / "middleware-1.db"

        self.store = CountingStore(
            self.db_path,
            "middleware-1"
        )

        self.registry = VersionedWorkerRegistry(
            "middleware-1",
            persistence_store=self.store
        )

    @staticmethod
    def worker(worker_id="worker-1", status="healthy"):
        return {
            "worker_id": worker_id,
            "host": "127.0.0.1",
            "port": 9101,
            "models": ["model-a"],
            "status": status,
            "active_requests": 0,
            "capacity": 4
        }

    def remote(self, version):
        return {
            **self.worker("worker-2"),
            "owner": "middleware-2",
            "version": version,
            "deleted": False
        }

    def fail_updates(self):
        with closing(sqlite3.connect(self.db_path)) as conn:
            with conn:
                conn.execute("""
                    CREATE TRIGGER fail_snapshot_update
                    BEFORE UPDATE ON registry_snapshot
                    BEGIN
                        SELECT RAISE(
                            ABORT,
                            'simulated write failure'
                        );
                    END
                """)

    def assert_disk_matches_memory(self):
        self.assertEqual(
            self.registry.export_persistent_state(),
            self.store.load_snapshot()
        )

    def test_local_registration_saved(self):
        self.registry.sync_local_workers([self.worker()])
        self.assert_disk_matches_memory()

    def test_remote_update_saved(self):
        self.assertEqual(
            self.registry.apply_remote(self.remote(7)),
            "added"
        )
        self.assert_disk_matches_memory()

    def test_local_tombstone_saved(self):
        self.registry.sync_local_workers([self.worker()])
        self.registry.sync_local_workers([])

        self.assertTrue(
            self.store.load_snapshot()["tombstones"]
        )
        self.assert_disk_matches_memory()

    def test_stale_update_does_not_save(self):
        self.registry.apply_remote(self.remote(7))
        before = self.store.saves

        self.assertEqual(
            self.registry.apply_remote(self.remote(6)),
            "stale"
        )
        self.assertEqual(self.store.saves, before)

    def test_duplicate_does_not_save(self):
        self.registry.apply_remote(self.remote(7))
        before = self.store.saves

        self.assertEqual(
            self.registry.apply_remote(self.remote(7)),
            "duplicate"
        )
        self.assertEqual(self.store.saves, before)

    def test_multiworker_sync_saves_once(self):
        self.registry.sync_local_workers([
            self.worker("worker-1"),
            self.worker("worker-3")
        ])

        self.assertEqual(self.store.saves, 1)

    def test_failed_local_write_rolls_back(self):
        self.registry.sync_local_workers([self.worker()])

        before = self.registry.export_persistent_state()
        self.fail_updates()

        with self.assertRaises(PersistenceError):
            self.registry.sync_local_workers([
                self.worker(status="busy")
            ])

        self.assertEqual(
            self.registry.export_persistent_state(),
            before
        )
        self.assert_disk_matches_memory()

    def test_failed_remote_write_rolls_back(self):
        self.registry.apply_remote(self.remote(7))

        before = self.registry.export_persistent_state()
        self.fail_updates()

        with self.assertRaises(PersistenceError):
            self.registry.apply_remote(self.remote(8))

        self.assertEqual(
            self.registry.export_persistent_state(),
            before
        )
        self.assert_disk_matches_memory()

    def test_invalid_batch_rolls_back(self):
        self.registry.sync_local_workers([self.worker()])

        before = self.registry.export_persistent_state()

        with self.assertRaises(KeyError):
            self.registry.sync_local_workers([
                self.worker("worker-3"),
                {"worker_id": "invalid"}
            ])

        self.assertEqual(
            self.registry.export_persistent_state(),
            before
        )
        self.assert_disk_matches_memory()

    def test_restart_preserves_version(self):
        self.registry.sync_local_workers([self.worker()])

        old_version = self.registry.get_local(
            "worker-1"
        )["version"]

        restored = VersionedWorkerRegistry(
            "middleware-1",
            persistence_store=self.store
        )

        restored.restore_persistent_state(
            self.store.load_snapshot()
        )

        restored.sync_local_workers([self.worker()])

        self.assertGreater(
            restored.get_local("worker-1")["version"],
            old_version
        )
        self.assertEqual(
            restored.export_persistent_state(),
            self.store.load_snapshot()
        )

    def test_concurrent_updates_remain_consistent(self):
        errors = []

        def update(version):
            try:
                self.registry.apply_remote(
                    self.remote(version)
                )
            except Exception as exc:
                errors.append(exc)

        threads = [
            threading.Thread(
                target=update,
                args=(version,)
            )
            for version in range(1, 21)
        ]

        for thread in threads:
            thread.start()

        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assert_disk_matches_memory()

        self.assertEqual(
            self.registry.get_remote(
                "worker-2",
                "middleware-2"
            )["version"],
            20
        )

    def test_wrong_store_owner_rejected(self):
        with self.assertRaises(ValueError):
            VersionedWorkerRegistry(
                "middleware-2",
                persistence_store=self.store
            )

    def test_persistence_remains_optional(self):
        registry = VersionedWorkerRegistry(
            "middleware-1"
        )

        registry.sync_local_workers([self.worker()])

        self.assertIsNotNone(
            registry.get_local("worker-1")
        )


if __name__ == "__main__":
    unittest.main()