"""
Sincronização de relógios físicos pelo algoritmo de Berkeley (Gusella & Zatti, 1989).

Não existe um relógio "certo" (UTC) no cluster: o objetivo é que todos os nós
CONCORDEM entre si. O líder eleito faz o papel de "time daemon":

  1. Pergunta a hora a cada nó vivo (GetTime) medindo o tempo de ida e volta (RTT).
  2. Estima o relógio do nó no instante da resposta: t_no + RTT/2  (compensa a rede).
     Leituras com RTT muito alto são descartadas (estimativa ruim).
  3. Calcula o deslocamento de cada nó em relação ao seu: offset = estimativa - t_lider.
  4. Média tolerante a falhas: relógios muito distantes da mediana (defeituosos) não
     entram na média, mas também são corrigidos.
  5. Envia a cada nó o AJUSTE (delta = média - offset_do_nó), e não a hora absoluta:
     assim o atraso da mensagem de ajuste não estraga a correção.
  6. O próprio líder também se ajusta (delta = média - 0).
"""
from __future__ import annotations

import statistics
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import grpc

from .pb import sentinela_pb2 as pb

if TYPE_CHECKING:
    from .node import Node


class BerkeleyTimeDaemon:
    def __init__(self, node: "Node"):
        self.node = node
        self.round = 0
        self._pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="berkeley")

    def _poll(self, peer: int):
        node = self.node
        h = node.header()
        t0 = node.clock.now()
        reply = node.stub(peer, "clock").GetTime(pb.TimeRequest(header=h, round=self.round),
                                                 timeout=node.params.rpc_timeout)
        t1 = node.clock.now()
        node.on_receive(reply.header)
        rtt = t1 - t0
        return peer, reply.node_time + rtt / 2 - t1, rtt

    def run_round(self) -> dict | None:
        node = self.node
        self.round += 1
        peers = sorted(node.alive_peers())
        offsets: dict[int, float] = {node.id: 0.0}
        rtts: dict[int, float] = {}
        for fut in [self._pool.submit(self._poll, p) for p in peers]:
            try:
                peer, off, rtt = fut.result()
            except grpc.RpcError:
                continue
            if rtt > node.params.max_rtt:
                node.log.event("BERKELEY_DESCARTE", f"nó {peer}: RTT {rtt*1000:.0f} ms alto demais", peer=peer, rtt=rtt)
                continue
            offsets[peer], rtts[peer] = off, rtt
        if len(offsets) < 2:
            return None

        med = statistics.median(offsets.values())
        voters = {p: o for p, o in offsets.items() if abs(o - med) <= node.params.outlier_threshold}
        excluded = sorted(set(offsets) - set(voters))
        avg = sum(voters.values()) / len(voters)
        deltas = {p: avg - o for p, o in offsets.items()}

        for p, d in deltas.items():
            if p == node.id:
                continue
            h = node.header()
            try:
                ack = node.stub(p, "clock").AdjustTime(pb.TimeAdjust(header=h, round=self.round, delta=d),
                                                       timeout=node.params.rpc_timeout)
                node.on_receive(ack.header)
            except grpc.RpcError:
                pass
        mode = node.clock.adjust(deltas[node.id])
        spread = max(offsets.values()) - min(offsets.values())
        node.log.event(
            "BERKELEY_RODADA",
            f"#{self.round}: dispersão antes {spread*1000:.1f} ms; média {avg*1000:+.1f} ms; "
            f"ajustes {{{', '.join(f'{p}: {d*1000:+.1f} ms' for p, d in sorted(deltas.items()))}}}"
            + (f"; fora da média: {excluded}" if excluded else ""),
            round=self.round, offsets=offsets, rtts=rtts, avg=avg, deltas=deltas,
            excluded=excluded, spread=spread, leader_mode=mode)
        return {"offsets": offsets, "deltas": deltas, "excluded": excluded}
