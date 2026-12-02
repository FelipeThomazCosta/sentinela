"""
Eleição de líder pelo algoritmo do Valentão (Bully), Garcia-Molina (1982).

Regra: o nó VIVO de MAIOR id é o líder.

Quando um nó P desconfia que não há líder (startup ou heartbeat atrasado):
  1. P envia ELEICAO para todos os nós com id maior que o seu.
  2. Se ninguém responde "OK" dentro do prazo -> P vence: vira líder e envia
     COORDENADOR para todos.
  3. Se algum responde "OK" -> P desiste e espera o COORDENADOR. Se ele não chegar
     dentro do prazo (o nó maior morreu no meio), P recomeça do passo 1.
Quando um nó Q recebe ELEICAO de um id menor:
  - responde "OK" (o "valentão" assume) e inicia a sua própria eleição.
  - Otimização: se Q já é o líder, só reanuncia COORDENADOR (evita trocar de mandato à toa).
"""
from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import TYPE_CHECKING

import grpc

from .pb import sentinela_pb2 as pb

if TYPE_CHECKING:
    from .node import Node


class BullyElection:
    def __init__(self, node: "Node"):
        self.node = node
        self._lock = threading.Lock()
        self._running = False
        self.coordinator_seen = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="eleicao")

    @property
    def running(self) -> bool:
        return self._running

    def start(self, reason: str) -> None:
        """Dispara uma eleição em segundo plano (no máximo uma por vez neste nó)."""
        with self._lock:
            if self._running:
                return
            self._running = True
        threading.Thread(target=self._run, args=(reason,), daemon=True, name="eleicao").start()

    # ------------------------------------------------------------------ passo a passo
    def _run(self, reason: str) -> None:
        node = self.node
        try:
            while not node.stopping.is_set():
                self.coordinator_seen.clear()
                node.leader_lost(reason)
                higher = sorted(p for p in node.peers if p > node.id)
                node.log.event("ELEICAO_INICIO", f"motivo: {reason}; enviando ELEICAO para {higher or 'ninguém'}",
                               reason=reason, targets=higher)
                oks = self._send_elections(higher)
                if not oks:
                    node.become_leader()
                    return
                if not self.coordinator_seen.is_set():
                    node.log.event("ELEICAO_AGUARDA", f"OK recebido de {oks}; aguardando COORDENADOR", oks=oks)
                if self.coordinator_seen.wait(node.params.coordinator_timeout) or \
                        (node.leader_id is not None and node.leader_id > node.id):
                    return
                reason = "COORDENADOR não chegou a tempo"
        finally:
            with self._lock:
                self._running = False

    def _send_elections(self, targets: list[int]) -> list[int]:
        node = self.node
        oks: list[int] = []
        futures = {}
        for p in targets:
            h = node.header()
            futures[self._pool.submit(node.stub(p, "cluster").Election,
                                      pb.ElectionMsg(header=h, candidate_id=node.id),
                                      timeout=node.params.election_timeout)] = p
        for fut in as_completed(futures):
            p = futures[fut]
            try:
                reply = fut.result()
                node.on_receive(reply.header)
                if reply.ok:
                    oks.append(p)
            except grpc.RpcError as e:
                node.log.event("SEM_RESPOSTA", f"nó {p} não respondeu à ELEICAO ({e.code().name})",
                               peer=p, code=e.code().name)
        return sorted(oks)

    # ------------------------------------------------------------------ mensagens recebidas
    def on_election(self, candidate_id: int) -> bool:
        """Recebeu ELEICAO de um id menor: responde OK e assume a disputa."""
        node = self.node
        if node.is_leader():
            # em segundo plano: o "OK" precisa voltar já, antes do prazo de quem perguntou
            threading.Thread(target=node.announce_coordinator, kwargs={"reannounce": True}, daemon=True).start()
        else:
            self.start(f"recebi ELEICAO do nó {candidate_id}")
        return True

    def on_coordinator(self) -> None:
        self.coordinator_seen.set()
