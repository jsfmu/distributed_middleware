"""SQLite persistence for the versioned worker registry."""

import sqlite3
import threading
from contextlib import closing
from pathlib import Path


class PersistenceError(RuntimeError):
    """Raised when persistent storage cannot be accessed safely."""


class PersistentRegistryStore:
    SCHEMA_VERSION = 1

    def __init__(self, db_path, node_id):
        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("node_id must be a non-empty string")

        self.node_id = node_id.strip()
        self.db_path = Path(db_path)
        self._lock = threading.RLock()

        try:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise PersistenceError(
                f"cannot create database directory: {exc}"
            ) from exc

        self._initialize()

    def _connect(self):
        return sqlite3.connect(
            str(self.db_path),
            timeout=10
        )

    def _initialize(self):
        with self._lock:
            try:
                with closing(self._connect()) as conn:
                    with conn:
                        check = conn.execute(
                            "PRAGMA quick_check"
                        ).fetchone()

                        if check is None or check[0] != "ok":
                            raise PersistenceError(
                                "SQLite database integrity check failed"
                            )

                        conn.execute("""
                            CREATE TABLE IF NOT EXISTS store_meta (
                                id INTEGER PRIMARY KEY CHECK (id = 1),
                                node_id TEXT NOT NULL,
                                schema_version INTEGER NOT NULL
                            )
                        """)

                        conn.execute("""
                            CREATE TABLE IF NOT EXISTS registry_snapshot (
                                id INTEGER PRIMARY KEY CHECK (id = 1),
                                snapshot_json TEXT NOT NULL,
                                updated_at REAL NOT NULL
                            )
                        """)

                        conn.execute("""
                            INSERT OR IGNORE INTO store_meta
                            (id, node_id, schema_version)
                            VALUES (1, ?, ?)
                        """, (
                            self.node_id,
                            self.SCHEMA_VERSION
                        ))

                        row = conn.execute("""
                            SELECT node_id, schema_version
                            FROM store_meta
                            WHERE id = 1
                        """).fetchone()

                        if row is None:
                            raise PersistenceError(
                                "database metadata is missing"
                            )

                        stored_node, stored_schema = row

                        if stored_node != self.node_id:
                            raise ValueError(
                                f"database belongs to {stored_node!r}, "
                                f"not {self.node_id!r}"
                            )

                        if stored_schema != self.SCHEMA_VERSION:
                            raise ValueError(
                                f"unsupported database schema: "
                                f"{stored_schema}"
                            )

            except sqlite3.Error as exc:
                raise PersistenceError(
                    f"SQLite initialization failed: {exc}"
                ) from exc