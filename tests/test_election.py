import sys
import unittest
from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src" / "middleware")
)

from election import LeaderElection, choose_leader


class FakePeers:
    def __init__(self):
        self.peers = [
            {"node_id": "middleware-1", "status": "healthy"},
            {"node_id": "middleware-3", "status": "healthy"},
        ]

    def get_all_peers(self):
        return [dict(peer) for peer in self.peers]

    def mark(self, node_id, status):
        next(
            p for p in self.peers if p["node_id"] == node_id
        )["status"] = status


class ElectionTests(unittest.TestCase):
    def setUp(self):
        self.peers = FakePeers()
        self.messages = []

        self.election = LeaderElection(
            lambda: "middleware-2",
            self.peers,
            on_announcement=self.messages.append,
            logger=lambda _: None
        )

    def test_fake_peers_choose_highest_number(self):
        leader, _ = choose_leader(
            "middleware-2",
            self.peers.get_all_peers()
        )
        self.assertEqual(leader, "middleware-3")

        leader, _ = choose_leader("middleware-9", [
            {"node_id": "middleware-10", "status": "healthy"}
        ])
        self.assertEqual(leader, "middleware-10")

    def test_failure_enters_election_needed_then_replaces(self):
        self.assertEqual(
            self.election.refresh()["leader_id"],
            "middleware-3"
        )

        self.peers.mark("middleware-3", "unavailable")

        state = self.election.refresh()
        self.assertIsNone(state["leader_id"])
        self.assertEqual(state["phase"], "election_needed")

        state = self.election.refresh()
        self.assertEqual(state["leader_id"], "middleware-2")
        self.assertEqual(state["role"], "leader")

    def test_removed_leader_is_replaced(self):
        self.election.refresh()

        self.peers.peers = [
            p for p in self.peers.peers
            if p["node_id"] != "middleware-3"
        ]

        self.assertEqual(
            self.election.refresh()["phase"],
            "election_needed"
        )
        self.assertEqual(
            self.election.refresh()["leader_id"],
            "middleware-2"
        )

    def test_recovers_and_re_elects(self):
        self.election.refresh()
        self.peers.mark("middleware-3", "unavailable")
        self.election.refresh()
        self.election.refresh()

        self.peers.mark("middleware-3", "healthy")

        self.assertEqual(
            self.election.refresh()["phase"],
            "election_needed"
        )
        self.assertEqual(
            self.election.refresh()["leader_id"],
            "middleware-3"
        )

    def test_repeated_refresh_preserves_term(self):
        first = self.election.refresh()
        again = self.election.refresh()

        self.assertEqual(first["term"], again["term"])
        self.assertEqual(len(self.messages), 1)

    def test_announcement_received_and_stale_rejected(self):
        self.election.refresh()

        result, state = self.election.receive_announcement({
            "sender_id": "middleware-3",
            "leader_id": "middleware-3",
            "term": 5
        })

        self.assertEqual(result, "accepted")
        self.assertEqual(state["term"], 5)

        result, _ = self.election.receive_announcement({
            "sender_id": "middleware-3",
            "leader_id": "middleware-3",
            "term": 4
        })

        self.assertEqual(result, "stale")
        self.assertEqual(self.election.status()["term"], 5)

    def test_duplicate_announcement(self):
        self.election.refresh()

        message = {
            "sender_id": "middleware-3",
            "leader_id": "middleware-3",
            "term": 5
        }

        self.assertEqual(
            self.election.receive_announcement(message)[0],
            "accepted"
        )
        self.assertEqual(
            self.election.receive_announcement(message)[0],
            "duplicate"
        )

    def test_conflicting_announcement_rejected(self):
        self.election.refresh()

        result, _ = self.election.receive_announcement({
            "sender_id": "middleware-1",
            "leader_id": "middleware-1",
            "term": 100
        })

        self.assertEqual(result, "conflict")

    def test_unknown_peer_does_not_win(self):
        self.peers.mark("middleware-3", "unknown")

        self.assertEqual(
            self.election.refresh()["leader_id"],
            "middleware-2"
        )


if __name__ == "__main__":
    unittest.main()
