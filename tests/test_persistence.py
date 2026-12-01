import sqlite3
import sys
import tempfile
import unittest
import copy
import threading

from contextlib import closing
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(ROOT / "src" / "middleware")
)

from persistence import PersistentRegistryStore, PersistenceError


class TestPersistentRegistryStore(unittest.TestCase):

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)

        self.db_path = (
            Path(self.tempdir.name) / "middleware-1.db"
        )

    def test_new_database_initialization(self):
        store = PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

        self.assertTrue(self.db_path.exists())
        self.assertEqual(store.node_id, "middleware-1")

    def test_existing_database_initialization(self):
        PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

        reopened = PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

        self.assertEqual(reopened.node_id, "middleware-1")

    def test_empty_database(self):
        PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

        with closing(sqlite3.connect(self.db_path)) as conn:
            row = conn.execute(
                "SELECT * FROM registry_snapshot"
            ).fetchone()

        self.assertIsNone(row)

    def test_wrong_node_id_rejected(self):
        PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

        with self.assertRaises(ValueError):
            PersistentRegistryStore(
                self.db_path,
                "middleware-2"
            )

    def test_incompatible_schema_rejected(self):
        PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

        with closing(sqlite3.connect(self.db_path)) as conn:
            with conn:
                conn.execute(
                    "UPDATE store_meta SET schema_version = 99"
                )

        with self.assertRaises(ValueError):
            PersistentRegistryStore(
                self.db_path,
                "middleware-1"
            )

    def test_corrupted_database_rejected(self):
        self.db_path.write_bytes(
            b"this is not a valid SQLite database"
        )

        with self.assertRaises(PersistenceError):
            PersistentRegistryStore(
                self.db_path,
                "middleware-1"
            )

    def test_inaccessible_database_rejected(self):
        self.db_path.mkdir()

        with self.assertRaises(PersistenceError):
            PersistentRegistryStore(
                self.db_path,
                "middleware-1"
            )

    def test_separate_node_databases(self):
        base = Path(self.tempdir.name)

        for i in range(1, 4):
            PersistentRegistryStore(
                base / f"middleware-{i}.db",
                f"middleware-{i}"
            )

        databases = list(base.glob("*.db"))

        self.assertEqual(len(databases), 3)


class TestSnapshotPersistence(unittest.TestCase):

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)

        self.db_path = (
            Path(self.tempdir.name) / "middleware-1.db"
        )

        self.store = PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

    def sample_snapshot(self):
        return {
            "node_id": "middleware-1",

            "local_workers": [
                {
                    "owner": "middleware-1",
                    "worker_id": "worker-1",
                    "version": 7,
                    "deleted": False,
                    "host": "127.0.0.1",
                    "port": 9101,
                    "status": "healthy",
                    "models": ["model-a"],
                    "hardware": {"cpu_cores": 4}
                }
            ],

            "remote_workers": [
                {
                    "owner": "middleware-2",
                    "worker_id": "worker-2",
                    "version": 3,
                    "deleted": False,
                    "host": "127.0.0.1",
                    "port": 9102,
                    "status": "unavailable",
                    "models": ["model-b"]
                }
            ],

            "tombstones": [
                {
                    "owner": "middleware-1",
                    "worker_id": "worker-3",
                    "version": 11,
                    "deleted": True
                },
                {
                    "owner": "middleware-2",
                    "worker_id": "worker-4",
                    "version": 5,
                    "deleted": True
                }
            ],

            "last_local_versions": {
                "worker-1": 7,
                "worker-3": 11
            }
        }

    def test_load_before_first_save(self):
        self.assertIsNone(
            self.store.load_snapshot()
        )

    def test_round_trip_after_reopen(self):
        original = self.sample_snapshot()

        self.store.save_snapshot(original)

        reopened = PersistentRegistryStore(
            self.db_path,
            "middleware-1"
        )

        self.assertEqual(
            reopened.load_snapshot(),
            original
        )

    def test_overwrite_preserves_updated_versions(self):
        state = self.sample_snapshot()

        self.store.save_snapshot(state)

        state["local_workers"][0]["version"] = 9
        state["last_local_versions"]["worker-1"] = 9

        self.store.save_snapshot(state)

        self.assertEqual(
            self.store.load_snapshot(),
            state
        )

    def test_invalid_local_counter_does_not_replace_snapshot(self):
        original = self.sample_snapshot()

        self.store.save_snapshot(original)

        invalid = copy.deepcopy(original)
        invalid["last_local_versions"]["worker-3"] = 10

        with self.assertRaises(ValueError):
            self.store.save_snapshot(invalid)

        self.assertEqual(
            self.store.load_snapshot(),
            original
        )

    def test_duplicate_worker_record_rejected(self):
        state = self.sample_snapshot()

        state["remote_workers"].append(
            copy.deepcopy(state["remote_workers"][0])
        )

        with self.assertRaises(ValueError):
            self.store.save_snapshot(state)

    def test_wrong_snapshot_owner_rejected(self):
        state = self.sample_snapshot()
        state["node_id"] = "middleware-2"

        with self.assertRaises(ValueError):
            self.store.save_snapshot(state)

    def test_invalid_json_and_nan_rejected(self):
        state = self.sample_snapshot()

        state["local_workers"][0]["cpu_load_1m"] = float("nan")

        with self.assertRaises(ValueError):
            self.store.save_snapshot(state)

    def test_corrupt_stored_snapshot_reports_error(self):
        self.store.save_snapshot(
            self.sample_snapshot()
        )

        with closing(sqlite3.connect(self.db_path)) as conn:
            with conn:
                conn.execute(
                    "UPDATE registry_snapshot "
                    "SET snapshot_json = ? WHERE id = 1",
                    ("not-valid-json",)
                )

        with self.assertRaises(PersistenceError):
            self.store.load_snapshot()

    def test_write_failure_preserves_previous_state(self):
        original = self.sample_snapshot()

        self.store.save_snapshot(original)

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

        updated = copy.deepcopy(original)

        updated["last_local_versions"]["worker-1"] = 8
        updated["local_workers"][0]["version"] = 8

        with self.assertRaises(PersistenceError):
            self.store.save_snapshot(updated)

        self.assertEqual(
            self.store.load_snapshot(),
            original
        )

    def test_concurrent_writes_are_complete_snapshots(self):
        snapshots = []

        for i in range(8):
            state = self.sample_snapshot()

            state["local_workers"][0]["version"] = 20 + i
            state["last_local_versions"]["worker-1"] = 20 + i

            snapshots.append(state)

        errors = []

        def writer(state):
            try:
                self.store.save_snapshot(state)
            except Exception as exc:
                errors.append(exc)

        threads = [
            threading.Thread(
                target=writer,
                args=(state,)
            )
            for state in snapshots
        ]

        for thread in threads:
            thread.start()

        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])

        self.assertIn(
            self.store.load_snapshot(),
            snapshots
        )

if __name__ == "__main__":
    unittest.main()