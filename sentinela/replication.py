"""
Controle de réplicas (Entrega 2): primário-backup do estado de cada chamada.

PROBLEMA (limitação da Entrega 1): o risco acumulado de uma chamada vivia só na memória
do líder. Quando o líder caía, o novo líder recomeçava do zero e o ALERTA só voltava
depois de juntar janelas suficientes de novo.

O QUE É REPLICADO: para cada chamada, o conjunto de janelas já decididas
(índice -> fala?, P(sintética), worker) e o indicador "ALERTA já emitido". As duas partes
só CRESCEM (união de conjuntos e OU lógico). Por isso:
  - aplicar a mesma atualização duas vezes não muda nada (idempotente);
  - aplicar atualizações fora de ordem dá o mesmo resultado (comutativo);
  - juntar as cópias de vários nós é só fazer a união (merge).
Isso dispensa ordenar as escritas entre réplicas, que seria o caro.

PROTOCOLO (primário-backup):
  1. O líder (primário) decide uma janela e grava no próprio estado.
  2. Envia Replicate a todos os nós vivos (backups) com o mandato atual.
  3. Modo "sync" (padrão): só devolve o veredito à central depois que pelo menos
     `replication_acks` backups confirmarem, ou o prazo `replication_timeout` estourar
     (aí registra REPLICACAO_DEGRADADA e segue: disponibilidade acima de durabilidade).
     Modo "async": envia e não espera. Modo "off": não replica (comparação).
  4. Um backup RECUSA escrita de mandato antigo ("fencing"): um líder que ficou isolado
     por uma partição e voltou não consegue sobrescrever nada; a recusa informa o mandato
     atual e ele deixa a liderança.
  5. Ao assumir a liderança, o novo líder faz ANTI-ENTROPIA: puxa o estado de todos os
     nós vivos (PullState), une tudo e empurra o resultado de volta (Replicate), para que
     todo mundo fique com a mesma cópia.

Com acks = 1, uma janela confirmada à central está em pelo menos 2 nós (líder + 1 backup):
o sistema tolera a queda do líder sem perder estado já confirmado. Como o líder replica em
TODOS os vivos, na prática o estado está em todos e tolera quedas em cascata.
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import grpc

from .pb import sentinela_pb2 as pb
from .pb import sentinela_pb2_grpc as rpc

if TYPE_CHECKING:
    from .node import Node

GC_ENDED_AFTER_S = 300.0


@dataclass
class CallReplica:
    windows: dict[int, tuple[bool, float, int]] = field(default_factory=dict)  # idx -> (fala, p, worker)
    alerted: bool = False
    alert_window: int = -1
    ended: bool = False
    updated: float = field(default_factory=time.monotonic)


class ReplicaStore:
    """Cópia local do estado das chamadas. Todo nó tem uma (o líder também)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._calls: dict[str, CallReplica] = {}

    # ---------------------------------------------------------------- escrita
    def record(self, call_id: str, idx: int, speech: bool, p: float, worker: int) -> None:
        with self._lock:
            c = self._calls.setdefault(call_id, CallReplica())
            c.windows.setdefault(idx, (speech, p, worker))
            c.updated = time.monotonic()

    def mark_alert(self, call_id: str, idx: int) -> bool:
        """Marca o ALERTA. Devolve True só na primeira vez (para não alertar duas vezes)."""
        with self._lock:
            c = self._calls.setdefault(call_id, CallReplica())
            if c.alerted:
                return False
            c.alerted, c.alert_window = True, idx
            return True

    def mark_ended(self, call_id: str) -> None:
        with self._lock:
            c = self._calls.setdefault(call_id, CallReplica())
            c.ended, c.updated = True, time.monotonic()

    def merge(self, st: pb.CallState) -> int:
        """União com uma cópia recebida. Devolve quantas janelas eram novas."""
        with self._lock:
            c = self._calls.setdefault(st.call_id, CallReplica())
            before = len(c.windows)
            for w in st.windows:
                c.windows.setdefault(w.window_idx, (w.speech, w.p_spoof, w.worker_id))
            if st.alerted:
                if not c.alerted or (0 <= st.alert_window < c.alert_window):
                    c.alert_window = st.alert_window
                c.alerted = True
            c.ended |= st.ended
            c.updated = time.monotonic()
            self._gc()
            return len(c.windows) - before

    def _gc(self) -> None:
        now = time.monotonic()
        for cid in [k for k, v in self._calls.items() if v.ended and now - v.updated > GC_ENDED_AFTER_S]:
            del self._calls[cid]

    # ---------------------------------------------------------------- leitura
    def window(self, call_id: str, idx: int) -> tuple[bool, float, int] | None:
        with self._lock:
            c = self._calls.get(call_id)
            return None if c is None else c.windows.get(idx)

    def risk_at(self, call_id: str, idx: int, n: int) -> tuple[float, int]:
        """Risco na janela idx = média das últimas n janelas COM FALA de índice <= idx.
        Só depende do áudio até aquele instante, então qualquer líder calcula o mesmo valor."""
        with self._lock:
            c = self._calls.get(call_id)
            if c is None:
                return 0.0, 0
            speech = sorted(k for k, (sp, _, _) in c.windows.items() if sp and k <= idx)
            recent = [c.windows[k][1] for k in speech[-n:]]
            return (sum(recent) / len(recent) if recent else 0.0), len(speech)

    def summary(self, call_id: str) -> tuple[int, bool]:
        with self._lock:
            c = self._calls.get(call_id)
            return (0, False) if c is None else (len(c.windows), c.alerted)

    def to_pb(self, call_id: str, only: list[int] | None = None) -> pb.CallState:
        with self._lock:
            c = self._calls.get(call_id) or CallReplica()
            keys = sorted(c.windows) if only is None else [k for k in only if k in c.windows]
            return pb.CallState(
                call_id=call_id, alerted=c.alerted, alert_window=c.alert_window, ended=c.ended,
                windows=[pb.WindowRecord(window_idx=k, speech=c.windows[k][0], p_spoof=c.windows[k][1],
                                         worker_id=c.windows[k][2]) for k in keys])

    def snapshot(self, active_only: bool = False) -> list[pb.CallState]:
        with self._lock:
            ids = [k for k, v in self._calls.items() if not (active_only and v.ended)]
        return [self.to_pb(cid) for cid in ids]


class Replicator:
    """Lado do líder: envia as escritas aos backups e faz a anti-entropia ao assumir."""

    def __init__(self, node: "Node"):
        self.node = node
        self.p = node.params
        self._pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix="replica")
        self.ready = threading.Event()      # anti-entropia concluída (o líder já tem o estado)
        self.ready.set()

    def _send(self, peer: int, state: pb.CallState, term: int):
        n = self.node
        reply = n.stub(peer, "replica").Replicate(
            pb.ReplicateMsg(header=n.header(), term=term, leader_id=n.id, state=state),
            timeout=self.p.replication_timeout)
        n.on_receive(reply.header)
        if not reply.accepted and reply.known_leader != n.id:   # recusa por um mandato MEU mais novo: ignora
            n.log.event("ESCRITA_RECUSADA", f"nó {peer} recusou minha escrita: estou no mandato {term}, "
                        f"ele conhece o mandato {reply.known_term} (líder {reply.known_leader})",
                        peer=peer, term=term, known_term=reply.known_term)
            n.step_down(reply.known_term, reply.known_leader, f"escrita recusada pelo nó {peer}")
        return reply.accepted

    def replicate(self, state: pb.CallState) -> tuple[int, int]:
        """Envia `state` aos backups. Devolve (confirmações, destinos)."""
        n, mode = self.node, self.p.replication_mode
        if mode == "off" or not n.is_leader():
            return 0, 0
        targets = sorted(n.alive_peers())
        if not targets:
            return 0, 0
        term = n.term
        futs = [self._pool.submit(self._send, p, state, term) for p in targets]
        if mode == "async":
            return 0, len(targets)
        need = min(self.p.replication_acks, len(targets))
        acks, pending = 0, set(futs)
        deadline = time.perf_counter() + self.p.replication_timeout
        while pending and acks < need:
            done, pending = wait(pending, timeout=max(0.0, deadline - time.perf_counter()),
                                 return_when=FIRST_COMPLETED)
            if not done:
                break
            for f in done:
                try:
                    acks += bool(f.result())
                except grpc.RpcError:
                    pass
        if acks < need:
            n.log.event("REPLICACAO_DEGRADADA", f"{state.call_id}: {acks}/{need} confirmações no prazo",
                        call=state.call_id, acks=acks, need=need)
        return acks, len(targets)

    def anti_entropy(self) -> None:
        """Chamado ao vencer a eleição: puxa o estado de todos, une e empurra de volta."""
        n = self.node
        if self.p.replication_mode == "off":     # comparação "sem réplicas": nada é recuperado
            return
        self.ready.clear()
        try:
            peers = sorted(n.alive_peers())
            got, new = [], 0

            def pull(peer):
                snap = n.stub(peer, "replica").PullState(
                    pb.StateQuery(header=n.header(), term=n.term, leader_id=n.id), timeout=self.p.rpc_timeout)
                n.on_receive(snap.header)
                return peer, snap

            for f in [self._pool.submit(pull, p) for p in peers]:
                try:
                    peer, snap = f.result()
                except grpc.RpcError:
                    continue
                got.append(peer)
                for st in snap.calls:
                    new += n.replicas.merge(st)
            merged = n.replicas.snapshot(active_only=True)
            for st in merged:                      # empurra a versão unida para todos
                self.replicate(st)
            n.log.event("ANTI_ENTROPIA", f"estado puxado de {got}: {new} janelas novas; "
                        f"{len(merged)} chamada(s) ativa(s) sincronizada(s)",
                        peers=got, new_windows=new, active_calls=len(merged))
        finally:
            self.ready.set()


class ReplicaService(rpc.ReplicaServicer):
    """Lado do backup."""

    def __init__(self, node: "Node"):
        self.n = node

    def Replicate(self, req, ctx):
        n = self.n
        L = n.on_receive(req.header)
        with n._state:
            stale = req.term < n.term or (req.term == n.term and n.leader_id is not None
                                           and req.leader_id != n.leader_id)
            known_term, known_leader = n.term, (-1 if n.leader_id is None else n.leader_id)
        if stale:
            n.log.event("ESCRITA_BLOQUEADA", f"recusei escrita do nó {req.leader_id} (mandato {req.term}); "
                        f"o mandato atual é {known_term} (líder {known_leader})", lamport=L,
                        leader=req.leader_id, term=req.term, known_term=known_term)
            return pb.ReplicateAck(header=n.header(), accepted=False, known_term=known_term,
                                   known_leader=known_leader)
        new = n.replicas.merge(req.state)
        n.log.event("REPLICA_GRAVADA", f"{req.state.call_id}: +{new} janela(s) do líder {req.leader_id}",
                    lamport=L, call=req.state.call_id, leader=req.leader_id, new=new,
                    wins=[w.window_idx for w in req.state.windows][:4])
        return pb.ReplicateAck(header=n.header(), accepted=True, known_term=known_term, known_leader=known_leader)

    def PullState(self, req, ctx):
        n = self.n
        L = n.on_receive(req.header)
        snap = n.replicas.snapshot()
        n.log.event("ESTADO_ENVIADO", f"{len(snap)} chamada(s) para o novo líder {req.leader_id}",
                    lamport=L, leader=req.leader_id, calls=len(snap))
        return pb.StateSnapshot(header=n.header(), calls=snap)
