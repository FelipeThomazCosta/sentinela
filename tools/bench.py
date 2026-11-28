"""
Análise de desempenho (Entrega 2): máquina única x sistema distribuído.

Experimentos
  vazao       Janelas analisadas por segundo, com a fila sempre cheia:
                - máquina única: 1 processo e P processos (multiprocessing), sem rede;
                - cluster: 1 líder + N workers (processos separados, gRPC, réplicas ligadas).
              O detector real custa ~1 ms por janela; para representar um modelo mais pesado
              (como o do TCC) cada janela gasta mais `--cost-ms` de CPU (Python puro, 1 núcleo
              por processo, como uma inferência de 1 thread).
  escala      Igual a `vazao`, mas o custo do modelo é uma ESPERA (`--model-mode espera`): cada worker
              se comporta como uma máquina independente com seu próprio recurso de inferência, uma
              janela por vez. Isola o ganho do sistema distribuído do limite físico de núcleos
              desta máquina e mostra até onde o coordenador escala.
  teto        Igual a `vazao` com custo 0: o que limita é o coordenador (parte serial).
  replicacao  Latência ponta a ponta de chamadas em TEMPO REAL com a replicação desligada,
              assíncrona, síncrona com 1 confirmação e síncrona com todas.

Uso
  python tools/bench.py vazao --cost-ms 20 --workers 1 2 3 4
  python tools/bench.py escala --cost-ms 20 --workers 1 2 4 6 8 --calls 24 --speed 60
  python tools/bench.py teto --workers 1 2 3
  python tools/bench.py replicacao
Resultados em experimentos/desempenho/<experimento>.json; figura: python tools/make_figures.py

Os números dependem da máquina (o JSON registra quantos núcleos ela tem). Numa máquina só,
todos os processos disputam os mesmos núcleos; é isso que o experimento `vazao` mostra.
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import platform
import shutil
import statistics
import subprocess
import sys
import threading
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

import grpc  # noqa: E402
import numpy as np  # noqa: E402
import soundfile as sf  # noqa: E402

from sentinela.config import ClusterConfig, Params  # noqa: E402
from sentinela.coordinator import CallSession  # noqa: E402
from sentinela.detector import Detector, pcm16_to_float  # noqa: E402
from sentinela.gateway import Gateway  # noqa: E402
from sentinela.node import burn_cpu, wait_model  # noqa: E402
from sentinela.pb import sentinela_pb2 as pb  # noqa: E402
from sentinela.pb import sentinela_pb2_grpc as rpc  # noqa: E402
from sentinela.replication import ReplicaStore  # noqa: E402

CALLS = sorted(f for f in os.listdir(os.path.join(ROOT, "calls")) if f.endswith(".wav"))
MODEL = os.path.join(ROOT, "models", "detector.npz")
OUT = os.path.join(ROOT, "experimentos", "desempenho")
ENV1 = {"OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MKL_NUM_THREADS": "1"}


def all_windows() -> list[bytes]:
    """Todas as janelas de 1 s das chamadas de exemplo, como o líder as monta."""
    out, p = [], Params()
    for f in CALLS:
        audio, sr = sf.read(os.path.join(ROOT, "calls", f), dtype="int16")
        s = CallSession(f, sr, p, ReplicaStore())
        chunk = int(p.chunk_s * sr)
        for seq, i in enumerate(range(0, len(audio) - chunk + 1, chunk)):
            out += [pcm for _, pcm, _ in s.add_chunk(seq, audio[i:i + chunk].tobytes())]
    return out


# ============================================================ máquina única (sem rede)
_DET, _COST, _MODE, _LOCK = None, 0.0, "cpu", threading.Lock()


def _init(cost, mode="cpu"):
    global _DET, _COST, _MODE
    for k, v in ENV1.items():
        os.environ[k] = v
    _DET, _COST, _MODE = Detector(MODEL), cost, mode


def _analyze(pcm):
    p, _ = _DET.score(pcm16_to_float(pcm), 8000)
    if _COST:
        if _MODE == "espera":
            wait_model(_COST, _LOCK)
        else:
            burn_cpu(_COST)
    return p


def local(cost: float, procs: int, n: int, mode: str = "cpu") -> dict:
    wins = all_windows()
    wins = (wins * (n // len(wins) + 1))[:n]
    t = time.perf_counter()
    if procs == 1:
        _init(cost, mode)
        for w in wins:
            _analyze(w)
    else:
        with mp.get_context("spawn").Pool(procs, initializer=_init, initargs=(cost, mode)) as pool:
            pool.map(_analyze, wins, chunksize=4)
    dt = time.perf_counter() - t
    return {"config": f"local {procs}p", "workers": 0, "procs": procs, "windows": n, "seconds": dt,
            "throughput": n / dt}


# ============================================================ cluster
class Cluster:
    def __init__(self, workers: int, cost: float, params: dict, tag: str, base_port: int = 50500,
                 mode: str = "cpu"):
        self.dir = os.path.join(OUT, "runs", tag)
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        self.leader = workers + 1               # maior id = líder pelo Bully
        self.nodes = {i: f"127.0.0.1:{base_port + i}" for i in range(1, workers + 2)}
        self.cluster = os.path.join(self.dir, "cluster.json")
        with open(self.cluster, "w", encoding="utf-8") as f:
            json.dump({"nodes": {str(k): v for k, v in self.nodes.items()}, "params": params}, f, indent=2)
        env = dict(os.environ, PYTHONPATH=ROOT, PYTHONUTF8="1", **ENV1)
        self.procs = []
        for nid in self.nodes:
            cmd = [sys.executable, "-m", "sentinela.node", "--id", str(nid), "--cluster", self.cluster,
                   "--log-dir", os.path.join(self.dir, "logs"), "--quiet", "--no-clock-skew"]
            if nid != self.leader:
                cmd += ["--model-cost-ms", str(cost), "--model-mode", mode]
            self.procs.append(subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.DEVNULL,
                                               stderr=subprocess.DEVNULL))
        self._wait_ready(workers)

    def _wait_ready(self, workers: int, timeout: float = 30.0) -> None:
        end = time.time() + timeout
        while time.time() < end:
            try:
                with grpc.insecure_channel(self.nodes[self.leader]) as ch:
                    st = rpc.ClusterStub(ch).GetStatus(pb.LeaderQuery(header=pb.Header()), timeout=0.5)
                if st.role == "LIDER" and len(st.alive) == workers:
                    time.sleep(1.5)             # termina eleição/anti-entropia de partida
                    return
            except grpc.RpcError:
                pass
            time.sleep(0.3)
        raise SystemExit("cluster não ficou pronto")

    def run_calls(self, n_calls: int, speed: float) -> dict:
        cfg = ClusterConfig.load(self.cluster)
        gws = [Gateway(cfg, os.path.join(ROOT, "calls", CALLS[i % len(CALLS)]), f"bench-{i}", speed,
                       os.path.join(self.dir, "logs"), verbose=False) for i in range(n_calls)]
        threads = [threading.Thread(target=g.run, daemon=True) for g in gws]
        t = time.perf_counter()
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        dt = time.perf_counter() - t
        lat = [l * 1000 for g in gws for _, l in g.verdicts.values()]
        return {"windows": len(lat), "seconds": dt, "throughput": len(lat) / dt,
                "lat_p50": float(np.percentile(lat, 50)), "lat_p95": float(np.percentile(lat, 95)),
                "lat_p99": float(np.percentile(lat, 99)), "failovers": sum(len(g.failovers) for g in gws)}

    def leader_events(self, kind: str) -> list[dict]:
        path = os.path.join(self.dir, "logs", f"node-{self.leader}.jsonl")
        with open(path, encoding="utf-8") as f:
            return [e for e in map(json.loads, f) if e["event"] == kind]

    def stop(self) -> None:
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


def cluster_throughput(workers: int, cost: float, calls: int, speed: float, reps: int,
                       mode: str = "cpu") -> dict:
    vals = []
    for r in range(reps):
        c = Cluster(workers, cost, {"window_deadline": 10.0}, f"vazao-{mode}-c{cost:g}-n{workers}-r{r}",
                    mode=mode)
        try:
            vals.append(c.run_calls(calls, speed))
        finally:
            c.stop()
    best = {k: statistics.median(v[k] for v in vals) for k in ("windows", "seconds", "throughput")}
    return {"config": f"cluster {workers}w", "workers": workers, **best,
            "throughput_reps": [v["throughput"] for v in vals]}


# ============================================================ experimentos
def machine_info() -> dict:
    return {"cpus": os.cpu_count(), "python": platform.python_version(), "system": platform.platform()}


def exp_vazao(a, cost: float, name: str, mode: str = "cpu") -> None:
    res = {"experiment": name, "cost_ms": cost, "model_mode": mode, "machine": machine_info(), "rows": []}
    n_local = max(200, int(4000 / max(cost, 1)))
    for procs in sorted({1, os.cpu_count() or 1}):
        r = local(cost, procs, n_local, mode)
        print(f"  {r['config']:<12} {r['throughput']:8.1f} janelas/s", flush=True)
        res["rows"].append(r)
    for w in a.workers:
        r = cluster_throughput(w, cost, a.calls, a.speed, a.reps, mode)
        print(f"  {r['config']:<12} {r['throughput']:8.1f} janelas/s  (repetições: "
              f"{', '.join(f'{x:.1f}' for x in r['throughput_reps'])})", flush=True)
        res["rows"].append(r)
    save(name, res)


def exp_replicacao(a) -> None:
    modes = [("off", "off", 1), ("async", "async", 1), ("sync k=1", "sync", 1), ("sync k=todos", "sync", 99)]
    res = {"experiment": "replicacao", "machine": machine_info(), "calls": a.rt_calls, "workers": 3, "rows": []}
    for label, mode, k in modes:
        c = Cluster(3, 0.0, {"replication_mode": mode, "replication_acks": k},
                    f"replicacao-{mode}-{k}")
        try:
            r = c.run_calls(a.rt_calls, 1.0)
            rep = [e["rep_ms"] for e in c.leader_events("VEREDITO")]
            deg = len(c.leader_events("REPLICACAO_DEGRADADA"))
        finally:
            c.stop()
        r.update(mode=label, rep_ms_p50=float(np.percentile(rep, 50)), rep_ms_p95=float(np.percentile(rep, 95)),
                 degraded=deg)
        print(f"  {label:<13} latência p50 {r['lat_p50']:6.1f} ms | p95 {r['lat_p95']:6.1f} ms | "
              f"espera da réplica p50 {r['rep_ms_p50']:5.2f} ms | degradadas {deg}", flush=True)
        res["rows"].append(r)
    save("replicacao", res)


def save(name: str, res: dict) -> None:
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, f"{name}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)
    print(f"== {path}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Análise de desempenho do Sentinela")
    ap.add_argument("experiment", choices=["vazao", "escala", "teto", "replicacao"])
    ap.add_argument("--cost-ms", type=float, default=20.0)
    ap.add_argument("--workers", type=int, nargs="+", default=[1, 2, 3, 4])
    ap.add_argument("--calls", type=int, default=8, help="chamadas simultâneas na medição de vazão")
    ap.add_argument("--speed", type=float, default=40.0, help="aceleração do áudio na medição de vazão")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--rt-calls", type=int, default=4, help="chamadas simultâneas em tempo real (replicacao)")
    a = ap.parse_args()
    print(f"== {a.experiment} | {machine_info()}", flush=True)
    if a.experiment == "vazao":
        exp_vazao(a, a.cost_ms, "vazao")
    elif a.experiment == "escala":
        exp_vazao(a, a.cost_ms, "escala", mode="espera")
    elif a.experiment == "teto":
        exp_vazao(a, 0.0, "teto")
    else:
        exp_replicacao(a)


if __name__ == "__main__":
    main()
