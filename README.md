# Distributed Middleware for AI Inference

A Python/Flask prototype of a distributed middleware layer for simulated AI inference. The system discovers workers, routes model requests, detects failures, shares versioned worker state between middleware nodes, and elects an advisory coordination leader.

The project is a **local distributed-systems simulation**, not a production inference platform. Inference workers simulate processing delay rather than running a real language model. The architecture demonstrates resource discovery and allocation, failure detection, gossip, versioned replication and eventual consistency, advisory leader election, and the cost of durable state storage.

## 1. Overview

A client sends an inference request to any middleware node. That node finds healthy workers advertising the requested model and forwards the request according to the selected routing policy. Workers register with a middleware node, send heartbeats, and can reconnect to another middleware node if necessary.

```text
                      Client
                         |
                  POST /infer
                         |
               +---------v---------+
               |   Middleware 1    |<--------+
               |      :8000        |         |
               +---------+---------+         |
                         |                   |
                peer discovery, gossip,      |
                versioned replication,       |
                advisory leader election     |
                         |                   |
            +------------+------------+      |
            |                         |      |
   +--------v--------+       +--------v-------+-+
   |  Middleware 2   |       |  Middleware 3    |
   |      :8001      |<----->|      :8002       |
   +-----------------+       +------------------+
            |                         |
            +------------+------------+
                         |
            Eligible local / remote workers
                         |
          +--------------+--------------+
          |              |              |
      Worker 1       Worker 2       Worker 3
       :9101          :9102          :9103
```

Each middleware node maintains **its own local worker registry, versioned remote worker records, and peer-health state**. Workers preferentially register with one middleware node, can switch registration targets after failures, and send periodic heartbeats. Middleware nodes exchange worker metadata through gossip, not through a central database.

Remote worker routing is **opt-in**: start middleware with `--distributed-routing` to consider trusted, fresh remote worker records. The registry uses **eventual consistency**, not a strongly consistent shared database.

**Typical request path:** client -> any healthy middleware -> select a compatible eligible local/remote worker -> simulated inference -> response. An advisory leader provides coordination diagnostics, but inference forwarding does not depend on a single leader.

## 2. Implemented Features

| Component                         | Function                                                                                                                                              |
| --------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| Worker registration and discovery | Records worker ID, address, supported models, capacity, and metadata; selects model-compatible workers.                                               |
| Heartbeats and failure detection  | Workers periodically report liveness and active request counts; a timed-out worker becomes unavailable.                                               |
| Load-aware routing                | Supports `round_robin`, `least_loaded`, `capacity_aware`, `power_of_two`, and `adaptive`.                                                             |
| Distributed inference routing     | Routes to eligible local or replicated remote workers; retries connection-establishment failures when safe.                                           |
| Middleware peer discovery         | Discovers peers and monitors their availability.                                                                                                      |
| Gossip                            | Exchanges worker state with randomly selected peers for eventual dissemination.                                                                       |
| Versioned replication             | Keeps owner-tagged worker records and tombstones; rejects stale updates to prevent deleted-state resurrection.                                        |
| Leader election                   | Elects the highest-priority healthy middleware node for **advisory** coordination.                                                                    |
| SQLite registry persistence       | Provides durable registry snapshot storage, validation, and restoration APIs. Full middleware startup/recovery wiring is being integrated separately. |

### Distributed mechanisms

- **Resource discovery:** Workers advertise their available models and scheduling metadata. A middleware node filters registered/replicated records by model and health before choosing a destination.
- **Gossip dissemination:** Middleware periodically exchanges worker state with a randomly selected peer (default interval 2 seconds and fanout 1), so knowledge can propagate over multiple rounds.
- **Versioned replication:** Worker state includes its owning middleware node and a monotonically increasing version. Merge logic rejects stale updates and retains newer deletion tombstones to prevent resurrection.
- **Failure handling:** Worker heartbeat timeouts mark failed workers unavailable, while per-request routing can retry a different worker after safe connection-establishment failures. Peer health drives leader reelection.
- **Advisory leader election:** The highest-priority healthy node (normally `middleware-3` in a three-node cluster) is selected for diagnostics. No quorum or distributed write lock is implied.
- **Persistence:** `PersistentRegistryStore` saves and restores validated SQLite snapshots for a node-owned versioned registry.

### Persistence integration (in progress)

SQLite-backed registry storage and tests are complete and merged. Integration with middleware startup and automatic restart recovery is still in progress.

**Limits of the design:** Leader election is not a quorum/consensus protocol and does not guarantee a unique leader under network partitions. Worker capacities are scheduling metadata, not enforced concurrency limits. Routing retries avoid ambiguous failures that could duplicate execution. Remote routing is restricted to known owners and an explicitly allowed address/port range by default.

## 3. Prerequisites and Installation

- Python 3 and `pip`
- Git
- Bash and `curl` for the cluster scripts (Git Bash on Windows, or a Unix-like shell)
- Local ports **8000–8002** (middleware) and **9101–9103** (workers) available

Clone the repository and work from its root:

```bash
git clone https://github.com/jsfmu/distributed_middleware.git
cd distributed_middleware
python -m venv .venv
```

Activate the environment:

```bash
# Windows Git Bash
source .venv/Scripts/activate
```

```bash
# Linux/macOS instead:
source .venv/bin/activate
```

Install dependencies:

```bash
python -m pip install -r requirements.txt
```

The commands below use `PYTHON=python` because some Git Bash environments resolve `python3` differently from the active virtual environment.

On Windows PowerShell, activate with `.venv\Scripts\Activate.ps1`; on Linux/macOS, use `source .venv/bin/activate`. The cluster scripts use Bash; the command examples below are written for **Windows Git Bash**, with `python` available on `PATH`.

## 4. Quick Start: Three Middleware Nodes and Three Workers

### Step 1 — Start middleware nodes

In the repository root, run:

```bash
MIDDLEWARE_ARGS="--distributed-routing --routing-policy adaptive" PYTHON=python bash scripts/start_middleware_nodes.sh 3
```

This starts `middleware-1`, `middleware-2`, and `middleware-3` on ports `8000`, `8001`, and `8002`. The script generates `run/peers.json` and writes process logs to `logs/`.

To test a fixed routing policy, replace `adaptive` with one of the four other policies. To restrict routing to each middleware's local workers, omit `--distributed-routing`. The environment variable `MIDDLEWARE_ARGS` passes extra command-line flags to each started middleware process.

### Step 2 — Start workers

```bash
PYTHON=python bash scripts/start_workers.sh 3 3
```

This starts `worker-1`, `worker-2`, and `worker-3` on ports `9101`, `9102`, and `9103`, with the model name `llama`. Each worker is given a preferred middleware node and the other nodes as fallback registration destinations. The script configures a 2-second worker heartbeat interval.

### Step 3 — Check cluster health

```bash
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8001/health
curl http://127.0.0.1:8002/health

curl http://127.0.0.1:8000/workers
curl http://127.0.0.1:8000/peers
curl http://127.0.0.1:8000/replication/workers
curl http://127.0.0.1:8000/election/status
```

Peer discovery and gossip are asynchronous; allow several seconds for nodes to observe each other. `GET /workers` shows directly registered workers, while `GET /replication/workers` also exposes replicated state.

With all three middleware nodes healthy, `middleware-3` should eventually be the advisory leader. This is an observation of each node's local election status, not a consensus proof.

To see request-routing metadata, use `curl -i` when sending an inference request. Successful responses include `X-Routing-Policy`, `X-Routing-Reason`, `X-Worker-Owner`, `X-Worker-Scope`, and `X-Routing-Attempts`. The last header is useful for verifying whether a safe retry occurred.

### Step 4 — Send an inference request

Using the included client:

```bash
python src/client.py --middleware-port 8000 --model llama --input "Hello from the client"
```

Or directly through HTTP:

```bash
curl -X POST http://127.0.0.1:8000/infer \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama","input":"test request"}'
```

A successful response identifies the selected worker and contains a **simulated** inference result. To inspect routing candidates:

```bash
curl "http://127.0.0.1:8000/routing/candidates?model=llama"
```

### Step 5 — Stop the cluster

```bash
PYTHON=python bash scripts/stop_all.sh
```

The script uses PID files in `run/`. On Windows/Git Bash, shell PIDs may not match native Windows Python PIDs; therefore **verify that ports are free before restarting**. If a port is still occupied, inspect the owning process and its command line before terminating it. Do not assume removing a PID file stops a running process.

## 5. Single-Node Manual Setup (Optional)

Instead of the cluster scripts, use separate terminals from the repository root:

```bash
# Terminal 1: middleware
python src/middleware/middleware.py --port 8000 --node-id middleware-1 --routing-policy adaptive
```

```bash
# Terminal 2: worker
python src/worker/worker.py --id worker-1 --port 9101 --models llama \
  --middleware 127.0.0.1:8000 --heartbeat-interval 2
```

```bash
# Terminal 3: client
python src/client.py --middleware-port 8000 --model llama --input "Single-node test"
```

For worker-side simulation, the worker accepts `--capacity`, `--delay`, `--jitter`, `--load-penalty`, `--heartbeat-interval`, and `--gpu`. It also supports comma-separated model names (`--models llama,vision`) and a fallback middleware list (`--middleware 127.0.0.1:8000,127.0.0.1:8001`).

Example heterogeneous worker (run in a separate terminal with unused port `9104`):

```bash
python src/worker/worker.py --id worker-4 --port 9104 --models llama \
  --middleware 127.0.0.1:8000,127.0.0.1:8001 \
  --capacity 8 --delay 0.4 --jitter 0.05 --load-penalty 0.3 \
  --heartbeat-interval 2
```

The `--capacity` value is **advertised metadata** used by routing; it does not strictly reject requests above the number of advertised slots. For a worker without middleware registration, use `--standalone`.

## 6. Routing Strategies

| Policy           | Selection method                                             | Main tradeoff                                                                 |
| ---------------- | ------------------------------------------------------------ | ----------------------------------------------------------------------------- |
| `round_robin`    | Rotates through compatible workers.                          | Simple, but ignores unequal load and speed.                                   |
| `least_loaded`   | Chooses the fewest active requests.                          | Reacts to load, but ignores capacity differences.                             |
| `capacity_aware` | Minimizes `active_requests / capacity`.                      | Handles heterogeneous advertised capacities, but depends on accurate metrics. |
| `power_of_two`   | Samples two workers, then chooses the less-loaded candidate. | Avoids scanning every candidate, but introduces randomness.                   |
| `adaptive`       | Chooses one of the above based on current worker conditions. | Can adjust to conditions, but its benefit depends on the workload.            |

### Routing implementation details

- **Round robin:** Thread-safe per-model rotation over compatible workers; does not inspect load.
- **Least loaded:** Select the lowest reported `active_requests` value; deterministic worker-ID tie-break.
- **Capacity aware:** Compute `utilization = active_requests / capacity` and choose the minimum. Workers with invalid capacities are not selected when valid alternatives exist; if _none_ have valid capacity, the selector falls back to round robin.
- **Power of two:** Randomly sample two compatible workers and select the one with lower reported load; resolve equal loads randomly.
- **Adaptive:** Select a policy _before_ each request based on current observed conditions, rather than combining numerical scores from several policies.

Adaptive conditions are evaluated in this order:

| Condition                                                  | Selected policy  | Reason                        |
| ---------------------------------------------------------- | ---------------- | ----------------------------- |
| Only one compatible worker                                 | `round_robin`    | `single_worker`               |
| Any missing/invalid load metric                            | `round_robin`    | `missing_load_information`    |
| All workers have zero active requests                      | `round_robin`    | `all_workers_idle`            |
| All capacities are valid, differ, and there is active load | `capacity_aware` | `different_worker_capacities` |
| Maximum load minus minimum load is at least 2              | `least_loaded`   | `load_imbalance`              |
| At least four candidates remain                            | `power_of_two`   | `large_worker_pool`           |
| Otherwise                                                  | `round_robin`    | `similar_worker_loads`        |

Because the rules are ordered, the capacity-aware branch can take priority over load imbalance in a heterogeneous worker pool. Adaptive routing is **heuristic**, not an online-learning optimizer. Its advantages depend on conditions and should not be generalized from one benchmark workload.

## 7. Monitoring and Diagnostic Endpoints

| Endpoint                              | Purpose                                                                |
| ------------------------------------- | ---------------------------------------------------------------------- |
| `GET /health`                         | Middleware health and leader summary.                                  |
| `GET /workers`                        | Locally registered worker records.                                     |
| `GET /peers`                          | Known middleware peers and last observed status.                       |
| `GET /gossip/received`                | Received gossip snapshots for inspection.                              |
| `GET /gossip/workers`                 | Consolidated gossip view.                                              |
| `GET /replication/workers`            | Versioned local records, remote records, and tombstones.               |
| `GET /routing/candidates?model=llama` | Workers eligible for local/remote inference routing.                   |
| `GET /election/status`                | Local advisory election state.                                         |
| `GET /election/coordination`          | Read-only diagnostic on the active leader; nonleaders return an error. |
| `POST /infer`                         | Inference request with `model` and `input`.                            |

Workers expose `GET /health`, `GET /metrics`, and `POST /infer` on their own ports. Middleware also uses `POST /register`, `POST /heartbeat`, and `POST /gossip` internally.

## 8. Tests

Run unit/regression tests from the repository root:

```bash
python -m unittest discover -s tests -p 'test_*.py' -v
```

Run the SQLite registry persistence-specific tests:

```bash
PYTHON=python bash scripts/test_persistent_registry.sh
```

The repository also provides integration scripts for multiple middleware nodes and leader election:

```bash
EXPECT_GOSSIP=1 PYTHON=python bash scripts/test_multi_node.sh all
PYTHON=python bash scripts/test_leader_election.sh
```

Typical test coverage includes registry validation, stale/duplicate replication updates, tombstones, peer discovery, election announcements, distributed inference routing, SQLite snapshot integrity, rollback on storage failure, metrics, and all five scheduling policies.

The Bash integration tests launch and terminate processes. Run them against a **clean cluster**, and confirm the required ports are available first. The current `common.sh` relies on `lsof` for port checks; some Windows Git Bash installations do not include `lsof`, and PID-file-based termination may not stop native Windows listener PIDs. For that environment, prefer direct Python tests and verify the port owners before running destructive integration tests. Do **not** assume `stop_all.sh` succeeded based only on its output.

### Manual verification scenarios

1. **Successful request:** With a three-node cluster running, send `POST /infer` to middleware-1, verify a worker responds, and inspect `/routing/candidates?model=llama`.
2. **Worker failure:** Terminate a _verified_ worker process, send inference requests through a surviving middleware, and confirm fallback routing; check that the failed worker eventually becomes unavailable (configured heartbeat timeout: 30 seconds).
3. **Leader failure:** Terminate the confirmed process for `middleware-3`, continue sending inference requests to `middleware-1`, and poll `/election/status` on both survivors until they select `middleware-2`.
4. **Replication consistency:** Register a worker and inspect `/replication/workers` on peers. A controlled newer deletion tombstone must supersede a stale live record.

The benchmark scripts below automate several of these scenarios; they intentionally inject failures and should not be used in a cluster that must remain available.

## 9. Performance and Fault-Tolerance Evaluation

Experiments used **simulated inference workers and local loopback networking**; results are representative of the configured local test environment, not wide-area deployment. Percentile estimates from five runs are preliminary, and different benchmark scripts may use different percentile conventions.

### 9.1 Routing policy comparison (earlier experiment)

Three heterogeneous workers were configured with advertised capacities of **8, 4, and 2**, base inference delays of **0.4, 0.5, and 0.7 seconds**, a load penalty of **0.3**, and a heartbeat interval of **0.2 seconds**. Each policy was tested with **60 requests**, **6 concurrent clients**, and **3 trials** (900 requests total); all 900 succeeded.

| Routing policy   | Mean latency (ms) | P95 latency (ms) | Throughput (req/s) |
| ---------------- | ----------------: | ---------------: | -----------------: |
| `round_robin`    |            759.10 |          1143.76 |               7.34 |
| `least_loaded`   |            706.25 |          1125.00 |               7.93 |
| `capacity_aware` |            687.98 |           932.88 |               8.30 |
| `power_of_two`   |            728.69 |          1136.42 |               7.96 |
| **`adaptive`**   |        **683.12** |       **929.67** |           **8.33** |

Compared with round robin, adaptive showed a **10.01% reduction in average latency**, **18.72% reduction in P95 latency**, and **13.53% increase in throughput** under this configuration. However, adaptive chose `capacity_aware` for **162/180 requests (90%)** and `round_robin` for **18/180 (10%)**. Its mean latency was only about **0.71% better than capacity aware**; these results do not establish an independent benefit from frequent switching or superiority across other workloads.

To reproduce the basic benchmark (the middleware must already be started with the _matching_ policy and workers with the model `llama`):

```bash
python tests/benchmark_routing.py --policy adaptive --model llama \
  --scenario heterogeneous --count 60 --concurrency 6 --trial 1
```

If you change `--policy`, restart the middleware with that same routing policy; the benchmark validates `/health` before proceeding. The script saves per-request CSVs and a trial summary to `results/routing/`. The original heterogeneous measurements used individually configured worker delays/capacities and should not be expected from the unmodified quick-start workers.

### 9.2 Worker failure and failover

Five trials intentionally stopped a worker while a compatible survivor remained. Heartbeat detection averaged **30.287 seconds**. The first _observed_ successful inference after the crash averaged **1.151 seconds**. **169/169 sampled inference requests succeeded**; safe retries were observed in the benchmark.

| Measure                             |     Mean |      P95 |
| ----------------------------------- | -------: | -------: |
| Failure detected                    | 30.287 s | 30.962 s |
| First successful observed inference |  1.151 s |  1.168 s |
| Confirmed retry                     |  5.346 s |  6.092 s |

The first successful probe is **not** a measurement of exact service downtime. Formal heartbeat detection and the request retry path are separate mechanisms.

### 9.3 Middleware leader failure

A three-node cluster was initialized with `middleware-3` as advisory leader. After terminating it, both surviving nodes agreed on `middleware-2` in all **5/5 trials**. **22/22 sampled inference requests succeeded**.

| Measure                                    |    Mean |     P95 |
| ------------------------------------------ | ------: | ------: |
| Both surviving peers detect leader failure | 3.613 s | 4.347 s |
| Replacement leader established             | 4.626 s | 5.059 s |
| First successful observed inference        | 2.658 s | 2.679 s |
| Coordination endpoint available            | 4.633 s | 5.061 s |

Inference remained available in sampled probes while leader election proceeded, illustrating that the elected leader is not a mandatory inference gateway.

### 9.4 Gossip and versioned state convergence

Three middleware nodes were used; each of five trials used unique worker IDs. The benchmark measured when **both remote nodes** observed the expected state.

| Operation                          | Mean full convergence |     P95 | Trials passed |
| ---------------------------------- | --------------------: | ------: | ------------: |
| Worker registration                |               3.623 s | 6.199 s |           5/5 |
| Controlled versioned gossip update |               2.446 s | 3.202 s |           5/5 |
| Controlled deletion tombstone      |               3.733 s | 6.468 s |           5/5 |

Reintroducing an older live version after a newer tombstone **did not resurrect the deleted worker** on any node in the final-state checks (5/5 trials). The test exercises controlled synthetic messages for versioned gossip and tombstones; it is not a full network-partition test. Fanout-1 randomized gossip accounts for variation in convergence time.

### 9.5 SQLite persistence overhead

The `VersionedWorkerRegistry` library was benchmarked with **8 simulated worker records**, **5 trials**, **50 measured operations per trial per mode**, and fresh temporary databases. The tests compare the same registry operations with no persistence store versus SQLite snapshot persistence. They are **single-process microbenchmarks**, not HTTP or inference benchmarks.

| Operation                   | In-memory mean (ms) | SQLite mean (ms) | Slowdown |
| --------------------------- | ------------------: | ---------------: | -------: |
| Local update                |              0.0413 |           5.2846 |  127.93x |
| Remote update               |              0.0196 |           4.2338 |  216.29x |
| Worker deletion             |              0.0357 |           5.1920 |  145.52x |
| Worker re-registration      |              0.0369 |           6.7311 |  182.45x |
| Direct SQLite snapshot save |                 N/A |           3.6872 |      N/A |
| Direct SQLite snapshot load |                 N/A |           1.0297 |      N/A |

SQLite adds a large **relative** cost compared with very fast in-memory updates, but the measured operations averaged several milliseconds. The persistence library provides durable snapshots and restoration primitives; **end-to-end middleware restart recovery is not measured by this microbenchmark**.

### 9.6 Benchmark commands and result locations

The following scripts were developed for the Phase 12 fault-tolerance branch. **Check that they are present in your checked-out branch before running them** (they may not all be merged into `main`):

```bash
# Requires a healthy multi-worker cluster; crashes worker-1
python scripts/run_worker_failure_trials.py

# Requires three healthy middleware nodes and compatible workers;
# intentionally crashes middleware-3
python scripts/benchmark_leader_failure.py --trial 1

# Requires three healthy middleware nodes; injects controlled gossip records
python scripts/benchmark_gossip_convergence.py --trial 1

# Uses in-process registries and temporary SQLite databases; no cluster needed
python scripts/benchmark_persistence_overhead.py --trials 5 --operations 50 --workers 8
```

Raw routing benchmark output is written to `results/routing/`; fault-tolerance and SQLite microbenchmark output is written to `results/fault_tolerance/`. These directories are ignored by Git. The test/benchmark setup is local, so wall-clock delays, OS scheduling, process startup, polling, and host performance all affect results.

## 10. Project Structure

```text
distributed_middleware/
├── README.md
├── requirements.txt
├── src/
│   ├── client.py
│   ├── middleware/
│   │   ├── middleware.py
│   │   ├── routing.py
│   │   ├── distributed_routing.py
│   │   ├── registry.py
│   │   ├── replication.py
│   │   ├── failure_detector.py
│   │   ├── peers.py
│   │   ├── gossip.py
│   │   ├── election.py
│   │   └── persistence.py
│   └── worker/
│       ├── worker.py
│       ├── heartbeat.py
│       └── metrics.py
├── scripts/                  # Cluster launch, tests, and benchmarks
├── tests/                    # Unit and regression tests
└── docs/                     # Project documentation
```

The `run/`, `logs/`, `results/`, and local database directories are generated during execution where needed.

## 11. Division of Work

| Area                         | Yingyu Gu                                                                                         | Joseph                                                                                           |
| ---------------------------- | ------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| Worker processes and client  | Middleware integration and routing interfaces                                                     | Worker implementation, registration, metrics, heartbeat sending, simulated inference, and client |
| Routing and failure handling | Routing strategies, distributed routing, retries/quarantine, heartbeat receiver, failure detector | Worker-side failure/reconnection behavior and workload tests                                     |
| Middleware membership        | Peer management, gossip reception, state merging                                                  | Gossip transport/sending and integration support                                                 |
| Replication and consistency  | Versioned registry integration, remote state handling                                             | Replication versions and conflict-resolution logic                                               |
| Leader election              | Priority-based advisory election and leader failover logic                                        | Crash/restart testing and integration support                                                    |
| Persistence and recovery     | SQLite snapshot store, registry persistence integration and tests                                 | Middleware startup/restart recovery integration                                                  |
| Evaluation                   | Worker/leader failure, gossip convergence, SQLite overhead                                        | Routing performance, throughput, concurrency, scalability                                        |
| Shared work                  | Architecture, integration, debugging, demonstrations, final documentation                         | Architecture, integration, debugging, demonstrations, final documentation                        |

The division above describes the principal areas of responsibility. Shared integration and review involved both team members.

## 12. Known Limitations

- Workers simulate inference; the system does not run real AI models.
- Experiments use local loopback networking, so they do not establish WAN-scale performance.
- Gossip provides eventual convergence, not immediate agreement between middleware nodes.
- Advisory leader election does not implement quorum consensus, fencing, or guaranteed single leadership during partitions.
- SQLite persistence of registry snapshots is implemented, but full middleware startup/restart integration and measured end-to-end recovery must be confirmed separately.
- Registry persistence and gossip do not by themselves guarantee that a recovered worker is reachable; revalidation is required before routing.
- The Bash process scripts can encounter PID differences on Windows/Git Bash; verify process ownership when cleaning up a cluster.

## 13. Troubleshooting

**Connection refused:** Verify the service is running with `curl http://127.0.0.1:8000/health`, inspect `logs/middleware-1.log`, and confirm the port is not occupied by an older process. Also check worker logs in `logs/worker-1.log` and verify the virtual environment is active.

**No worker supports the model:** Start the workers with `MODELS=llama` (the cluster-script default); check `GET /workers` and `GET /routing/candidates?model=llama`.

**Nodes disagree immediately after startup:** Allow time for peer discovery, gossip, and leader election; check `/peers`, `/replication/workers`, and `/election/status` on each node.

**Restarted process does not bind its port:** `stop_all.sh` may have left a native Windows process running. From Git Bash on Windows, inspect port ownership using `netstat -ano | findstr ":8000"` (or `:8001`, `:8002`, `:9101`, etc.) and the command line of the returned PID through PowerShell `Get-CimInstance Win32_Process`. **Only terminate PIDs after confirming they belong to this project**; avoid killing every Python process or assuming stale `run/*.pid` files correspond to native listener PIDs.

**Need a different Python executable:** Prefix scripts with `PYTHON=python` or another appropriate interpreter path.

**Workers register but remote inference does not work:** Remote routing is off unless `--distributed-routing` is set. Inspect `/routing/candidates?model=llama`, peer health, and the remote owner/host/port restrictions. Defaults allow `127.0.0.1` and worker ports `9100–9199`; external deployment needs explicitly configured trust and address restrictions.

**Leader election seems inconsistent immediately after a crash:** Wait for the peer-discovery cycle, then inspect `/peers` and `/election/status` on **both** survivors. Advisory leadership is derived from their local health views and is not quorum consensus.

---

**Course project:** CS249 Distributed Systems. The purpose of this system is to demonstrate resource discovery and allocation, gossip-based dissemination, versioned replication, fault detection, advisory leader election, and the durability/performance tradeoff in distributed middleware.
