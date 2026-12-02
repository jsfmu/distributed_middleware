# Graph Report - distributed_middleware  (2026-12-01)

## Corpus Check
- Corpus is ~21,411 words - fits in a single context window. You may not need a graph.

## Summary
- 649 nodes · 1237 edges · 36 communities (22 shown, 14 thin omitted)
- Extraction: 90% EXTRACTED · 10% INFERRED · 0% AMBIGUOUS · INFERRED: 121 edges (avg confidence: 0.87)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- Registry Persistence Sync
- Peer Registry and Gossip Tests
- Registry Storage Records
- SQLite Persistence Store
- Replication Versioning Tests
- Project Proposal Concepts
- Cross-Module Test Fixtures
- Leader Election
- Distributed Routing Quarantine
- Registry Durability Tests
- Worker Heartbeat and Inference
- Versioned Local and Remote State
- Worker Metrics and Capacity
- Middleware Core and Election API
- Multi-Node Integration Script
- Gossip Validation and Replication Tests
- Gossip Merge Tests
- Client and Benchmark
- Peer Discovery Tests
- Routing Policy Tests
- Routing Candidate Builder
- Gossip Receiver Tests
- Shell Test Helpers
- Peer Discovery and Leader Broadcast
- Routing Policies
- Gossip Export and Receive
- Peer Join and Seeding
- Gossip Transport
- Middleware Routing Tests
- Leader Election Script
- Failure Detector
- Middleware Startup Script
- Worker Startup Script
- Shutdown Script
- Persistent Registry Script

## God Nodes (most connected - your core abstractions)
1. `VersionedWorkerRegistry` - 42 edges
2. `PeerRegistry` - 24 edges
3. `state()` - 24 edges
4. `PersistentRegistryStore` - 22 edges
5. `TestRegistryDurability` - 21 edges
6. `TestVersionedRegistry` - 18 edges
7. `ReplicatedWorkerRegistry` - 17 edges
8. `TestRegistryPersistence` - 17 edges
9. `TestGossipMerge` - 16 edges
10. `TestSnapshotPersistence` - 15 edges

## Surprising Connections (you probably didn't know these)
- `In-Memory Worker Registry` --semantically_similar_to--> `Lightweight Replicated Registry`  [INFERRED] [semantically similar]
  README.md → docs/CS249_ Proposal.pdf
- `Capacity Aware Routing` --conceptually_related_to--> `Preble: Efficient Distributed Prompt Scheduling for LLM Serving`  [INFERRED]
  README.md → docs/CS249_ Proposal.pdf
- `Adaptive Routing` --implements--> `Load-Aware Request Routing`  [INFERRED]
  README.md → docs/CS249_ Proposal.pdf
- `Distributed Middleware for AI Inference (README)` --implements--> `CS249 Project Proposal: Distributed Middleware for AI Inference`  [INFERRED]
  README.md → docs/CS249_ Proposal.pdf
- `Heartbeats and Failure Detection` --implements--> `Failure Detection and Rerouting`  [INFERRED]
  README.md → docs/CS249_ Proposal.pdf

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Five Middleware Routing Policies** — readme_round_robin, readme_least_loaded, readme_capacity_aware, readme_power_of_two, readme_adaptive_routing [EXTRACTED 1.00]
- **Related Literature Grounding the Proposal** — docs_cs249__proposal_preble, docs_cs249__proposal_microservice_orchestrator, docs_cs249__proposal_blockchain_service_registry, docs_cs249__proposal_scalardl [EXTRACTED 1.00]

## Communities (36 total, 14 thin omitted)

### Community 0 - "Registry Persistence Sync"
Cohesion: 0.06
Nodes (4): VersionedWorkerRegistry, TestRegistryPersistence, TestVersionedMiddlewareEndpoints, TestVersionedRegistry

### Community 1 - "Peer Registry and Gossip Tests"
Cohesion: 0.06
Nodes (10): PeerRegistry, fake_state(), free_port(), TestGossipLoop, TestGossipMessage, TestGossipRound, TestPeerSelection, TestSendGossip (+2 more)

### Community 3 - "SQLite Persistence Store"
Cohesion: 0.10
Nodes (4): PersistenceError, PersistentRegistryStore, TestPersistentRegistryStore, TestSnapshotPersistence

### Community 4 - "Replication Versioning Tests"
Cohesion: 0.09
Nodes (5): state(), TestComparison, TestResolveUpdate, TestUpdateSequences, TestVersionFormat

### Community 5 - "Project Proposal Concepts"
Cohesion: 0.09
Nodes (22): Blockchain-Based Distributed Service Registry and Discovery in 6G Core (Chen et al.), Evaluation Metrics (latency, throughput, recovery time, load distribution, scalability), Failure Detection and Rerouting, Gossip and Leader Election, Load-Aware Request Routing, Microservice Orchestrator for Decentralised Smart Manufacturing (Mueggenburg et al.), Preble: Efficient Distributed Prompt Scheduling for LLM Serving, CS249 Project Proposal: Distributed Middleware for AI Inference (+14 more)

### Community 7 - "Leader Election"
Cohesion: 0.11
Nodes (6): choose_leader(), LeaderElection, loop(), priority(), ElectionTests, FakePeers

### Community 8 - "Distributed Routing Quarantine"
Cohesion: 0.16
Nodes (5): WorkerQuarantine, candidates(), TestDistributedCandidates, TestDistributedInferEndpoints, worker()

### Community 9 - "Registry Durability Tests"
Cohesion: 0.17
Nodes (3): CountingStore, TestRegistryDurability, update()

### Community 10 - "Worker Heartbeat and Inference"
Cohesion: 0.13
Nodes (10): build_payload(), heartbeat_loop(), start_heartbeat_thread(), _run_event_loop(), compute_delay(), get_metrics(), health(), infer() (+2 more)

### Community 11 - "Versioned Local and Remote State"
Cohesion: 0.16
Nodes (11): apply_update(), bump_version(), compare_versions(), _conflict_key(), get_version(), is_duplicate(), is_stale(), resolve_update() (+3 more)

### Community 13 - "Middleware Core and Election API"
Cohesion: 0.16
Nodes (10): build_consolidated_worker_view(), election_coordination(), election_status(), health(), list_consolidated_gossip_workers(), list_peers(), list_received_gossip(), list_replicated_workers() (+2 more)

### Community 14 - "Multi-Node Integration Script"
Cohesion: 0.22
Nodes (13): check(), cleanup(), infer_worker_id(), peer_status_on(), replicated_worker_count_on(), scenario_crash(), scenario_independent(), scenario_join() (+5 more)

### Community 15 - "Gossip Validation and Replication Tests"
Cohesion: 0.17
Nodes (3): validate_gossip_message(), TestVersionedGossipFlow, worker()

### Community 17 - "Client and Benchmark"
Cohesion: 0.28
Nodes (6): main(), format_counts(), main(), percentile(), save_csv(), send_request()

### Community 18 - "Peer Discovery Tests"
Cohesion: 0.16
Nodes (4): IsolatedMiddlewareTest, mock_response(), TestPeerDiscovery, TestPeerEndpoints

### Community 20 - "Routing Candidate Builder"
Cohesion: 0.21
Nodes (6): build_routing_candidates(), _eligible(), safe_to_retry(), worker_key(), get_routing_candidates(), infer()

### Community 22 - "Shell Test Helpers"
Cohesion: 0.21
Nodes (6): middleware_list(), middleware_port(), port_in_use(), common.sh script, start_process(), write_peers_file()

### Community 23 - "Peer Discovery and Leader Broadcast"
Cohesion: 0.17
Nodes (4): broadcast_leader_announcement(), discover_peers_once(), start_peer_discovery(), discovery_loop()

### Community 24 - "Routing Policies"
Cohesion: 0.33
Nodes (7): choose_routing_policy(), has_valid_capacity(), select_worker(), select_worker_capacity_aware(), select_worker_least_loaded(), select_worker_power_of_two(), select_worker_round_robin()

### Community 25 - "Gossip Export and Receive"
Cohesion: 0.22
Nodes (6): export_gossip_state(), receive_election_announcement(), receive_gossip(), receive_heartbeat(), register_worker(), sync_local_replication()

### Community 27 - "Gossip Transport"
Cohesion: 0.48
Nodes (6): build_gossip_message(), gossip_once(), select_gossip_peers(), send_gossip(), start_gossip(), gossip_loop()

### Community 29 - "Leader Election Script"
Cohesion: 0.50
Nodes (4): check_leader(), MIDDLEWARE_ARGS, PYTHON, test_leader_election.sh script

## Knowledge Gaps
- **10 isolated node(s):** `PYTHON`, `MIDDLEWARE_ARGS`, `Client`, `Advertised Worker Capacity`, `Monitoring Endpoints (/health, /workers, /metrics)` (+5 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 190 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **14 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `VersionedWorkerRegistry` connect `Registry Persistence Sync` to `Registry Storage Records`, `Cross-Module Test Fixtures`, `Distributed Routing Quarantine`, `Registry Durability Tests`, `Versioned Local and Remote State`, `Middleware Core and Election API`, `Gossip Validation and Replication Tests`?**
  _High betweenness centrality (0.198) - this node is a cross-community bridge._
- **Are the 22 inferred relationships involving `VersionedWorkerRegistry` (e.g. with `validate_gossip_message()` and `TestDistributedInferEndpoints`) actually correct?**
  _`VersionedWorkerRegistry` has 22 INFERRED edges - model-reasoned connections that need verification._
- **What connects `PYTHON`, `MIDDLEWARE_ARGS`, `Client` to the rest of the system?**
  _10 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Registry Persistence Sync` be split into smaller, more focused modules?**
  _Cohesion score 0.06464646464646465 - nodes in this community are weakly interconnected._
- **Why does `ReplicatedWorkerRegistry` connect `Registry Storage Records` to `Registry Persistence Sync`, `Cross-Module Test Fixtures`?**
  _High betweenness centrality (0.069) - this node is a cross-community bridge._
- **Are the 14 inferred relationships involving `PeerRegistry` (e.g. with `TestDistributedInferEndpoints` and `.setUp()`) actually correct?**
  _`PeerRegistry` has 14 INFERRED edges - model-reasoned connections that need verification._
- **Should `Peer Registry and Gossip Tests` be split into smaller, more focused modules?**
  _Cohesion score 0.06280193236714976 - nodes in this community are weakly interconnected._