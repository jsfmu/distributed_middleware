import sqlite3
import sys
import tempfile
import unittest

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


if __name__ == "__main__":
    unittest.main()