"""Verify local recovery does not require an active advisory leader."""

import copy
import sys
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "middleware"))

import middleware


class RecoveryWithoutLeaderTest(unittest.TestCase):

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.db = Path(self.temp.name) / "middleware-1.db"

        self.saved = {
            "node": middleware.NODE_ID,
            "store": middleware.persistence_store,
            "registry": middleware.replicated_registry,
            "workers": copy.deepcopy(middleware.worker_registry),
            "recovery": copy.deepcopy(middleware.recovery_state),
        }

        middleware.NODE_ID = "middleware-1"
        middleware.worker_registry.clear()

        self.client = middleware.app.test_client()

    def tearDown(self):
        middleware.NODE_ID = self.saved["node"]
        middleware.persistence_store = self.saved["store"]
        middleware.replicated_registry = self.saved["registry"]

        middleware.worker_registry.clear()
        middleware.worker_registry.update(self.saved["workers"])

        with middleware.recovery_lock:
            middleware.recovery_state.clear()
            middleware.recovery_state.update(self.saved["recovery"])

    def register(self):
        return self.client.post("/register", json={
            "worker_id": "bench-worker-1",
            "host": "127.0.0.1",
            "port": 9101,
            "models": ["llama"],
        })

    def test_local_recovery_does_not_require_a_leader(self):
        middleware.recover_from_disk(self.db)

        self.assertEqual(self.register().status_code, 201)

        # Simulate process restart.
        middleware.worker_registry.clear()

        # Leader election is unavailable during recovery.
        with patch.object(
            middleware.leader_election,
            "status",
            return_value={
                "leader_id": None,
                "phase": "election_needed",
            },
        ):
            middleware.recover_from_disk(self.db)

            pending = self.client.get("/recovery/status").get_json()

            self.assertEqual(
                pending["pending_local"],
                ["bench-worker-1"],
            )

            election = self.client.get("/election/status").get_json()
            self.assertIsNone(election["leader_id"])

            # Re-registration should still succeed.
            self.assertEqual(self.register().status_code, 201)

            status = self.client.get("/recovery/status").get_json()

            self.assertTrue(status["recovery_complete"])
            self.assertEqual(status["pending_local"], [])

            # Worker should be eligible for local routing.
            candidates = self.client.get(
                "/routing/candidates?model=llama"
            ).get_json()

            self.assertEqual(candidates["local_count"], 1)


if __name__ == "__main__":
    unittest.main()