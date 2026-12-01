"""SQLite persistence for the versioned worker registry."""

import sqlite3
import json
import time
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

    def _validate_snapshot(self, snapshot):
        """
        Validate a persistent registry snapshot.

        A snapshot contains local workers, remote workers,
        tombstones, and local version counters.
        """

        if not isinstance(snapshot, dict):
            raise ValueError("snapshot must be a dictionary")

        if snapshot.get("node_id") != self.node_id:
            raise ValueError(
                "snapshot node_id does not match database owner"
            )

        for field in (
            "local_workers",
            "remote_workers",
            "tombstones"
        ):
            if not isinstance(snapshot.get(field), list):
                raise ValueError(f"{field} must be a list")

        counters = snapshot.get("last_local_versions")

        if not isinstance(counters, dict):
            raise ValueError(
                "last_local_versions must be a dictionary"
            )

        for worker_id, version in counters.items():
            if (
                not isinstance(worker_id, str)
                or not worker_id.strip()
            ):
                raise ValueError(
                    "invalid worker ID in local version counters"
                )

            if type(version) is not int or version < 0:
                raise ValueError(
                    "local version counters must be "
                    "nonnegative integers"
                )

        seen = set()

        for field in (
            "local_workers",
            "remote_workers",
            "tombstones"
        ):
            for record in snapshot[field]:
                if not isinstance(record, dict):
                    raise ValueError(
                        f"{field} contains a non-dictionary record"
                    )

                owner = record.get("owner")
                worker_id = record.get("worker_id")
                version = record.get("version")
                deleted = record.get("deleted")

                if (
                    not isinstance(owner, str)
                    or not owner.strip()
                ):
                    raise ValueError(
                        "worker owner must be a non-empty string"
                    )

                if (
                    not isinstance(worker_id, str)
                    or not worker_id.strip()
                ):
                    raise ValueError(
                        "worker_id must be a non-empty string"
                    )

                if type(version) is not int or version < 0:
                    raise ValueError(
                        "worker version must be a "
                        "nonnegative integer"
                    )

                if (
                    type(deleted) is not bool
                    or deleted != (field == "tombstones")
                ):
                    raise ValueError(
                        "worker deleted flag does not "
                        "match its section"
                    )

                if (
                    field == "local_workers"
                    and owner != self.node_id
                ):
                    raise ValueError(
                        "local record must belong to this middleware"
                    )

                if (
                    field == "remote_workers"
                    and owner == self.node_id
                ):
                    raise ValueError(
                        "remote record cannot claim local ownership"
                    )

                key = (owner, worker_id)

                if key in seen:
                    raise ValueError(
                        f"duplicate worker record: "
                        f"{owner}/{worker_id}"
                    )

                seen.add(key)

                if (
                    owner == self.node_id
                    and counters.get(worker_id, -1) < version
                ):
                    raise ValueError(
                        f"local version counter is behind "
                        f"{worker_id} record"
                    )

    def save_snapshot(self, snapshot):
        """
        Atomically replace the stored registry snapshot.

        Invalid snapshots are rejected before writing.
        SQLite rolls back failed transactions.
        """

        with self._lock:
            self._validate_snapshot(snapshot)

            try:
                payload = json.dumps(
                    snapshot,
                    sort_keys=True,
                    allow_nan=False
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"snapshot is not valid JSON data: {exc}"
                ) from exc

            try:
                with closing(self._connect()) as conn:
                    with conn:
                        conn.execute("""
                            INSERT INTO registry_snapshot
                                (id, snapshot_json, updated_at)
                            VALUES (1, ?, ?)
                            ON CONFLICT(id) DO UPDATE SET
                                snapshot_json = excluded.snapshot_json,
                                updated_at = excluded.updated_at
                        """, (payload, time.time()))

            except sqlite3.Error as exc:
                raise PersistenceError(
                    f"SQLite snapshot save failed: {exc}"
                ) from exc

    def load_snapshot(self):
        """
        Load the saved registry snapshot.

        Returns None if no snapshot exists.
        Raises PersistenceError for invalid stored data.
        """

        with self._lock:
            try:
                with closing(self._connect()) as conn:
                    row = conn.execute("""
                        SELECT snapshot_json
                        FROM registry_snapshot
                        WHERE id = 1
                    """).fetchone()

            except sqlite3.Error as exc:
                raise PersistenceError(
                    f"SQLite snapshot load failed: {exc}"
                ) from exc

            if row is None:
                return None

            try:
                snapshot = json.loads(row[0])
                self._validate_snapshot(snapshot)

            except (ValueError, TypeError) as exc:
                raise PersistenceError(
                    f"invalid stored snapshot: {exc}"
                ) from exc

            return snapshot