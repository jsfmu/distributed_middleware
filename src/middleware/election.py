

import threading
import time


def priority(node_id):
    suffix = node_id.rpartition("-")[2]
    number = int(suffix) if suffix.isascii() and suffix.isdecimal() else -1
    return number, node_id


def choose_leader(node_id, peers):
    if not isinstance(node_id, str) or not node_id.strip():
        raise ValueError("node_id must be a nonempty string")

    eligible = {node_id}

    for peer in peers:
        if (
            isinstance(peer, dict)
            and isinstance(peer.get("node_id"), str)
            and peer["node_id"].strip()
            and peer.get("status") == "healthy"
        ):
            eligible.add(peer["node_id"])

    return max(eligible, key=priority), sorted(eligible, key=priority)


class LeaderElection:
    def __init__(
        self, node_id_fn, peer_registry,
        on_announcement=None, interval=1.0, logger=print
    ):
        self.node_id_fn = node_id_fn
        self.peer_registry = peer_registry
        self.on_announcement = on_announcement
        self.interval = interval
        self.logger = logger

        self.lock = threading.Lock()
        self.leader_id = None
        self.term = 0
        self.phase = "election_needed"
        self.changed_at = time.time()

        self.stop_event = threading.Event()
        self.thread = None

    def _snapshot_locked(self, eligible):
        node_id = self.node_id_fn()

        return {
            "node_id": node_id,
            "leader_id": self.leader_id,
            "term": self.term,
            "phase": self.phase,
            "role": (
                "electing" if self.phase != "active"
                else "leader" if self.leader_id == node_id
                else "follower"
            ),
            "leader_healthy": (
                self.phase == "active"
                and self.leader_id in eligible
            ),
            "eligible_nodes": eligible,
            "last_changed_at": self.changed_at,
            "algorithm": "priority_health_advisory",
            "consensus": False,
        }

    def status(self):
        _, eligible = choose_leader(
            self.node_id_fn(),
            self.peer_registry.get_all_peers()
        )
        with self.lock:
            return self._snapshot_locked(eligible)

    def refresh(self):
        node_id = self.node_id_fn()
        candidate, eligible = choose_leader(
            node_id,
            self.peer_registry.get_all_peers()
        )

        announcement = None
        log = None

        with self.lock:
            if self.phase == "active" and self.leader_id != candidate:
                old = self.leader_id
                self.leader_id = None
                self.phase = "election_needed"
                self.changed_at = time.time()

                log = (
                    f"[ELECTION NEEDED] node={node_id} "
                    f"old={old} candidate={candidate}"
                )

            elif self.phase == "election_needed":
                self.term += 1
                self.leader_id = candidate
                self.phase = "active"
                self.changed_at = time.time()

                announcement = {
                    "sender_id": node_id,
                    "leader_id": candidate,
                    "term": self.term,
                }

                log = (
                    f"[LEADER ELECTED] node={node_id} "
                    f"leader={candidate} term={self.term}"
                )

            state = self._snapshot_locked(eligible)

        if log and self.logger:
            self.logger(log)

        if announcement is not None and self.on_announcement:
            try:
                self.on_announcement(announcement)
            except Exception as exc:
                if self.logger:
                    self.logger(
                        f"[ELECTION ANNOUNCE ERROR] "
                        f"node={node_id}: {exc}"
                    )

        return state

    def receive_announcement(self, message):
        if not isinstance(message, dict):
            return "invalid", self.status()

        sender = message.get("sender_id")
        leader = message.get("leader_id")
        term = message.get("term")

        if (
            not isinstance(sender, str) or not sender
            or not isinstance(leader, str) or not leader
            or type(term) is not int or term < 1
        ):
            return "invalid", self.status()

        local_id = self.node_id_fn()
        candidate, eligible = choose_leader(
            local_id,
            self.peer_registry.get_all_peers()
        )

        # Never blindly trust another node's leader claim.
        if (
            sender == local_id
            or sender not in eligible
            or leader != candidate
        ):
            return "conflict", self.status()

        with self.lock:
            if term < self.term:
                outcome = "stale"

            elif (
                term == self.term
                and self.leader_id == leader
                and self.phase == "active"
            ):
                outcome = "duplicate"

            else:
                # Local logical epoch, not a quorum-consensus term.
                self.term = max(self.term, term)
                self.leader_id = leader
                self.phase = "active"
                self.changed_at = time.time()
                outcome = "accepted"

            state = self._snapshot_locked(eligible)

        if outcome == "accepted" and self.logger:
            self.logger(
                f"[LEADER ANNOUNCEMENT] node={local_id} "
                f"sender={sender} leader={leader} term={term}"
            )

        return outcome, state

    def start(self):
        if self.thread and self.thread.is_alive():
            return

        self.stop_event.clear()

        def loop():
            while not self.stop_event.is_set():
                try:
                    self.refresh()
                except Exception as exc:
                    if self.logger:
                        self.logger(
                            f"[ELECTION ERROR] "
                            f"node={self.node_id_fn()}: {exc}"
                        )

                self.stop_event.wait(self.interval)

        self.thread = threading.Thread(
            target=loop,
            name="leader-election",
            daemon=True
        )
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=2)
