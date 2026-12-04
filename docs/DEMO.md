# Demo Sequence (about 5 minutes)

This script shows resource discovery, routing, worker failure, leader failure, and middleware restart recovery on one machine. Run every command from the repository root, in order. Before starting, check that ports 8000–8002 and 9101–9103 are free.

Middleware ports: `middleware-1 = 8000`, `middleware-2 = 8001`, `middleware-3 = 8002`.
Worker ports: `worker-1 = 9101`, `worker-2 = 9102`, `worker-3 = 9103`.
Process IDs are stored in `run/<name>.pid` and logs in `logs/<name>.log`.

A small helper keeps the JSON output readable:

```bash
j() { curl -s "$@" | python3 -m json.tool; }
```

## 1. Start the cluster (30 s)

Three middleware nodes with distributed routing, and three workers spread across them:

```bash
bash scripts/stop_all.sh
MIDDLEWARE_ARGS="--distributed-routing" bash scripts/start_middleware_nodes.sh 3
bash scripts/start_workers.sh 3 3
sleep 5
```

**Say:** each middleware has its own SQLite database in `data/`, and each worker registers with one preferred middleware.

## 2. Resource discovery through gossip (30 s)

```bash
j 127.0.0.1:8000/workers                 # only middleware-1's own worker
j 127.0.0.1:8000/replication/workers     # local + remote workers learned by gossip
```

**Show:** `local_count` is 1 and `fresh_remote_count` is 2. Middleware-1 knows all three workers without a central database.

## 3. Inference and routing (30 s)

```bash
for i in 1 2 3 4 5 6; do
  curl -s -X POST 127.0.0.1:8000/infer -H 'Content-Type: application/json' \
    -d '{"model":"llama","input":"hello"}' | python3 -c 'import json,sys; print(json.load(sys.stdin).get("worker_id"))'
done
j "127.0.0.1:8000/routing/candidates?model=llama"
```

**Show:** requests are served by different workers, including remote ones.

## 4. Worker failure (60 s)

```bash
kill -9 "$(cat run/worker-1.pid)"
for i in 1 2 3 4; do
  curl -s -X POST 127.0.0.1:8000/infer -H 'Content-Type: application/json' \
    -d '{"model":"llama","input":"hello"}' | python3 -c 'import json,sys; print(json.load(sys.stdin).get("worker_id"))'
done
```

**Show:** inference keeps working on `worker-2` and `worker-3`. After the heartbeat timeout, `j 127.0.0.1:8000/workers` shows `worker-1` as unavailable.

## 5. Leader failure and election (60 s)

```bash
j 127.0.0.1:8000/election/status          # note leader_id (normally middleware-3)
kill -9 "$(cat run/middleware-3.pid)"
sleep 10
j 127.0.0.1:8000/election/status          # new leader_id
j 127.0.0.1:8001/election/status          # same leader on the other survivor
```

**Show:** the survivors agree on a new leader, and inference through `127.0.0.1:8000/infer` still works.

## 6. Middleware restart recovery (90 s)

```bash
kill -9 "$(cat run/middleware-2.pid)"
sleep 2
MIDDLEWARE_ARGS="--distributed-routing" bash scripts/start_middleware_nodes.sh 1 2
j 127.0.0.1:8001/recovery/status          # restored_local = 1, pending_local = ["worker-2"]
sleep 10
j 127.0.0.1:8001/recovery/status          # reverified_workers = ["worker-2"], pending_local = []
j 127.0.0.1:8001/replication/workers      # worker-2's version continued, not reset to 0
```

**Show:** `worker-2` moved from `pending_local` to `reverified_workers` once it re-registered.

**Expect:** `recovery_complete` stays `false`, and `unverified_remote` still lists `middleware-1/worker-1` and `middleware-3/worker-3`. That is correct: worker-1 (killed in step 4) and middleware-3 (killed in step 5) are gone, so nobody can confirm those records, and middleware-2 never routes to them. After the grace period (about 45 s), `recovery_timed_out` becomes `true`.

**Say:** middleware-2 reloaded its worker records and versions from SQLite, kept them unroutable until the worker re-registered, and refuses to trust records that no live peer can confirm. No leader was needed.

To show a fully clean recovery (`recovery_complete = true`), run step 6 on a fresh cluster before steps 4 and 5, or run `bash scripts/test_restart_recovery.sh`.

## 7. Stop everything

```bash
bash scripts/stop_all.sh
```

## If something goes wrong

- **A port is already in use:** run `bash scripts/stop_all.sh`. If the port is still taken, a process was started without a PID file; find it with `lsof -nP -iTCP:8000 -sTCP:LISTEN` and stop it with `pkill -f src/middleware/middleware.py` and `pkill -f src/worker/worker.py`.
- **Never run two demos or cluster tests at once** (for example, from two terminals). They share ports and `run/*.pid` files and will interfere with each other.
- **`pending_local` never empties in step 6:** the worker may have failed over to another middleware during the outage. Wait for the grace period (about 45 s); `recovery_timed_out` then becomes `true`.
- **Use `127.0.0.1`, not `localhost`:** on macOS `localhost` may resolve to IPv6, which the servers do not listen on.
- **Wrong leader in step 5:** kill whichever node `leader_id` names, not necessarily middleware-3.
