import csv, statistics, sys, tempfile, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "middleware"))
from persistence import PersistentRegistryStore
from registry import VersionedWorkerRegistry

def make_snapshot(n):
    reg = VersionedWorkerRegistry("middleware-1")
    reg.sync_local_workers([{
        "worker_id": f"worker-{i}", "host": "127.0.0.1", "port": 9100 + i % 100,
        "models": ["model-a"], "status": "healthy", "active_requests": 0,
        "capacity": 4} for i in range(n)])
    return reg.export_persistent_state()

rows = []
for n in (10, 100, 1000):
    snap = make_snapshot(n)
    with tempfile.TemporaryDirectory() as d:
        store = PersistentRegistryStore(Path(d) / "m1.db", "middleware-1")
        saves, loads = [], []
        for _ in range(50):
            t = time.perf_counter(); store.save_snapshot(snap); saves.append(time.perf_counter() - t)
            t = time.perf_counter(); store.load_snapshot();     loads.append(time.perf_counter() - t)
    rows.append({"workers": n,
                 "save_ms_median": statistics.median(saves) * 1000,
                 "load_ms_median": statistics.median(loads) * 1000})
    print(rows[-1])

out = ROOT / "results" / "persistence_latency.csv"
out.parent.mkdir(exist_ok=True)
with out.open("w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=rows[0]); w.writeheader(); w.writerows(rows)
