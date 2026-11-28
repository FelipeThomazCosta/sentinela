"""
Mostra o estado do cluster consultando cada nó (GetStatus).

Uso: python -m sentinela.status [--cluster cluster.json] [--watch]
"""
from __future__ import annotations

import argparse
import time
from datetime import datetime

import grpc

from .config import ClusterConfig
from .pb import sentinela_pb2 as pb
from .pb import sentinela_pb2_grpc as rpc


def snapshot(cfg: ClusterConfig) -> list[str]:
    rows, clocks = [], {}
    for nid, addr in sorted(cfg.nodes.items()):
        try:
            with grpc.insecure_channel(addr) as ch:
                st = rpc.ClusterStub(ch).GetStatus(pb.LeaderQuery(header=pb.Header()), timeout=0.5)
            clocks[nid] = st.clock
            rows.append((nid, st))
        except grpc.RpcError:
            rows.append((nid, None))
    ref = sorted(clocks.values())[len(clocks) // 2] if clocks else 0.0
    out = [f"{'nó':>3} {'papel':<9} {'líder':>5} {'mandato':>7} {'relógio':>14} {'Δ mediana':>10} "
           f"{'Lamport':>8} {'janelas':>8}  vivos (visão do líder)"]
    for nid, st in rows:
        if st is None:
            out.append(f"{nid:>3} {'FORA':<9}")
            continue
        clock = datetime.fromtimestamp(st.clock).strftime("%H:%M:%S.%f")[:-3]
        out.append(f"{nid:>3} {st.role:<9} {st.leader_id:>5} {st.term:>7} {clock:>14} "
                   f"{(st.clock - ref) * 1000:>+8.1f}ms {st.lamport:>8} {st.windows_processed:>8}  "
                   f"{list(st.alive) if st.role == 'LIDER' else ''}")
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cluster", default="cluster.json")
    ap.add_argument("--watch", action="store_true", help="atualiza a cada segundo")
    a = ap.parse_args()
    cfg = ClusterConfig.load(a.cluster)
    while True:
        lines = snapshot(cfg)
        if a.watch:
            print("\033[2J\033[H" + time.strftime("%H:%M:%S"), flush=True)
        print("\n".join(lines), flush=True)
        if not a.watch:
            break
        time.sleep(1)


if __name__ == "__main__":
    main()
