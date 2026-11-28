"""
Nó de análise do Sentinela.

Todos os nós rodam o MESMO programa e expõem os mesmos serviços gRPC numa única porta:
  CallAnalysis  -> recebe chamadas da central (só o líder aceita)
  Worker        -> analisa janelas de áudio (qualquer nó)
  Cluster       -> eleição Bully, heartbeat, consulta de líder e status
  Clock         -> leitura/ajuste do relógio físico (Berkeley)
  Replica       -> cópia do estado das chamadas (Entrega 2, primário-backup)
  Fault         -> injeção de falhas de rede para os testes (Entrega 2)

Papéis decididos em tempo de execução:
  LIDER    : distribui janelas, agrega risco, envia heartbeats, sincroniza relógios
  SEGUIDOR : analisa janelas, monitora o líder pelos heartbeats
  ELEICAO  : sem líder conhecido, eleição em andamento

Uso:
  python -m sentinela.node --id 1 --cluster cluster.json
  (opcionais: --clock-offset 2.5 --clock-drift-ppm 300 --log-dir logs --drop-rate 0.2)
"""
from __future__ import annotations

import argparse
import os
import random
import signal
import threading
import time
from concurrent import futures

import grpc

from .berkeley import BerkeleyTimeDaemon
from .clocks import LamportClock, PhysicalClock
from .config import ClusterConfig
from .coordinator import CallCoordinator
from .detector import Detector, pcm16_to_float
from .election import BullyElection
from .eventlog import EventLog
from .faults import FaultClientInterceptor, FaultInjector, FaultServerInterceptor, FaultService
from .pb import sentinela_pb2 as pb
from .pb import sentinela_pb2_grpc as rpc
from .replication import ReplicaService, ReplicaStore, Replicator

CHANNEL_OPTIONS = [
    # reconecta rápido quando um nó volta (o padrão do gRPC chega a 120 s de espera)
    ("grpc.initial_reconnect_backoff_ms", 300),
    ("grpc.min_reconnect_backoff_ms", 300),
    ("grpc.max_reconnect_backoff_ms", 1500),
    ("grpc.max_receive_message_length", 8 * 1024 * 1024),
]


def wait_model(ms: float, lock: threading.Lock) -> None:
    """Emula um modelo que roda num recurso próprio da máquina (GPU/acelerador): a janela espera
    `ms` sem ocupar os núcleos compartilhados, e a máquina faz uma inferência por vez (lock).
    Usado só na análise de desempenho para emular workers em máquinas independentes."""
    with lock:
        time.sleep(ms / 1000)


def burn_cpu(ms: float) -> None:
    """Gasta `ms` milissegundos de CPU desta thread em Python puro (segura o GIL, como uma
    inferência de modelo em CPU de 1 núcleo). Usado só na análise de desempenho."""
    end = time.thread_time() + ms / 1000
    x = 0
    while time.thread_time() < end:
        for i in range(200):
            x += i * i


class Node:
    def __init__(self, node_id: int, cfg: ClusterConfig, clock: PhysicalClock, detector: Detector,
                 log_dir: str = "logs", inject_delay_ms: float = 0.0, quiet: bool = False,
                 faults: FaultInjector | None = None, model_cost_ms: float = 0.0,
                 model_mode: str = "cpu"):
        self.id = node_id
        self.cfg = cfg
        self.params = cfg.params
        self.peers = {i: a for i, a in cfg.nodes.items() if i != node_id}
        self.clock = clock
        self.lamport = LamportClock()
        self.detector = detector
        self.inject_delay_ms = inject_delay_ms
        self.model_cost_ms = model_cost_ms
        self.model_mode = model_mode
        self._model_lock = threading.Lock()
        quiet_events = {"DESPACHO", "RESULTADO", "TAREFA_RECEBIDA", "RESULTADO_ENVIADO", "VEREDITO",
                        "REPLICA_GRAVADA", "MENSAGEM_DESCARTADA"} if quiet else set()
        self.log = EventLog(node_id, clock, self.lamport, log_dir, quiet=quiet_events)
        self.stopping = threading.Event()

        self._state = threading.RLock()
        self.leader_id: int | None = None
        self.term = 0
        self._last_heartbeat = time.perf_counter()
        self._alive: set[int] = set()            # visão do líder: seguidores que responderam
        self.windows_processed = 0

        self.faults = faults or FaultInjector()
        self.faults.on_drop = lambda method, reason: self.log.event(
            "MENSAGEM_DESCARTADA", f"{method.rsplit('/', 1)[-1]}: {reason}", method=method, reason=reason)
        # todo canal para outro nó passa pelo interceptador de falhas (partição de rede simulada)
        self._channels = {p: grpc.intercept_channel(grpc.insecure_channel(a, options=CHANNEL_OPTIONS),
                                                    FaultClientInterceptor(self.faults))
                          for p, a in self.peers.items()}
        self._stubs = {p: {"cluster": rpc.ClusterStub(ch), "clock": rpc.ClockStub(ch), "worker": rpc.WorkerStub(ch),
                           "replica": rpc.ReplicaStub(ch)}
                       for p, ch in self._channels.items()}
        self._bcast = futures.ThreadPoolExecutor(max_workers=16, thread_name_prefix="broadcast")

        self.replicas = ReplicaStore()
        self.replicator = Replicator(self)
        self.election = BullyElection(self)
        self.berkeley = BerkeleyTimeDaemon(self)
        self.coordinator = CallCoordinator(self)

    # ------------------------------------------------------------------ utilidades
    def stub(self, peer: int, service: str):
        return self._stubs[peer][service]

    def header(self) -> pb.Header:
        """Cabeçalho de toda mensagem enviada: envio é um evento -> tick de Lamport."""
        return pb.Header(sender_id=self.id, lamport=self.lamport.tick(), phys_ts=self.clock.now())

    def on_receive(self, header: pb.Header) -> int:
        """Toda mensagem recebida atualiza o relógio de Lamport: max(local, recebido) + 1."""
        return self.lamport.update(header.lamport)

    def is_leader(self) -> bool:
        return self.leader_id == self.id

    def role(self) -> str:
        if self.leader_id is None:
            return "ELEICAO"
        return "LIDER" if self.is_leader() else "SEGUIDOR"

    def alive_peers(self) -> set[int]:
        with self._state:
            return set(self._alive)

    def suspect(self, peer: int) -> None:
        """Falha de comunicação com `peer`: sai da lista de vivos até responder a um heartbeat."""
        with self._state:
            was_alive = peer in self._alive
            self._alive.discard(peer)
        if was_alive:
            self.log.event("NO_SUSPEITO", f"nó {peer} removido da lista de vivos", peer=peer)

    # ------------------------------------------------------------------ transições de papel
    def leader_lost(self, reason: str) -> None:
        with self._state:
            if self.leader_id is not None and self.leader_id != self.id:
                self.log.event("LIDER_DESCARTADO", f"deixo de seguir o líder {self.leader_id} ({reason})",
                               old_leader=self.leader_id, reason=reason)
            self.leader_id = None

    def become_leader(self) -> None:
        if self.is_leader():
            self.announce_coordinator(reannounce=True)
            return
        with self._state:
            self.term += 1
            self.leader_id = self.id
            self._alive = set()
        self.log.event("LIDER_ELEITO", f"sou o novo líder (mandato {self.term})", term=self.term)
        self.announce_coordinator()
        # réplicas: antes de atender chamadas, junta o estado que os outros nós guardaram
        if self.is_leader():
            self.replicator.anti_entropy()

    def announce_coordinator(self, reannounce: bool = False, depth: int = 0) -> None:
        """Envia COORDENADOR a todos; quem responde passa a contar como vivo."""
        def send(p):
            h = self.header()
            try:
                ack = self.stub(p, "cluster").Coordinator(
                    pb.CoordinatorMsg(header=h, leader_id=self.id, term=self.term), timeout=self.params.rpc_timeout)
                self.on_receive(ack.header)
                return p, ack.known_term, ack.known_leader, ack.accepted
            except grpc.RpcError:
                return None
        replies = [r for r in self._bcast.map(send, sorted(self.peers)) if r is not None]
        alive = {r[0] for r in replies}
        # só conta mandato vindo de OUTRO líder (o meu próprio anúncio pode ter chegado antes)
        # (resposta "sem líder" = o nó está no meio de uma eleição: não indica mandato concorrente)
        highest = max((t for _, t, leader, _ in replies if leader not in (self.id, -1)), default=0)
        refused = sorted(p for p, _, _, ok in replies if not ok)
        with self._state:
            self._alive = alive
        self.log.event("COORDENADOR_ENVIADO", f"{'re' if reannounce else ''}anunciado para {sorted(alive)} "
                       f"(mandato {self.term})" + (f"; recusado por {refused}" if refused else ""),
                       alive=sorted(alive), term=self.term, refused=refused)
        if (highest >= self.term or refused) and depth < 2 and self.is_leader():
            # voltei de uma queda sem saber o mandato atual: pulo para o próximo e reanuncio
            with self._state:
                self.term = max(highest, self.term) + 1
            self.log.event("MANDATO_CORRIGIDO", f"mandato {highest} já existia; passo para {self.term}",
                           term=self.term)
            self.announce_coordinator(reannounce=True, depth=depth + 1)

    def step_down(self, known_term: int, known_leader: int, reason: str) -> None:
        """Descobri que existe mandato mais novo que o meu: deixo de ser líder (fencing).
        Pelo Bully, se meu id for o maior vivo, a eleição que começa aqui me devolve a
        liderança, mas com mandato novo e depois de juntar o estado dos outros nós."""
        with self._state:
            if not self.is_leader() or known_term <= self.term or known_leader == self.id:
                return
            old = self.term
            self.term = known_term
            self.leader_id = None
        self.log.event("MANDATO_SUPERADO", f"meu mandato {old} caducou: o nó {known_leader} lidera o mandato "
                       f"{known_term} ({reason}); deixo a liderança e convoco eleição",
                       old_term=old, known_term=known_term, known_leader=known_leader)
        self.election.start("mandato superado")

    def accept_leader(self, leader: int, term: int, via: str) -> bool:
        """Recebeu COORDENADOR/HEARTBEAT de `leader`. Devolve False se o mandato é antigo."""
        if leader < self.id:
            # Bully: um nó de id menor se declarou líder, mas eu (maior) estou vivo -> desafio
            self.election.start(f"{via} do nó {leader}, que tem id menor")
            return True
        with self._state:
            # mandato antigo, ou o mesmo mandato reivindicado por outro líder (um mandato tem um líder só)
            stale = term < self.term or (term == self.term and self.leader_id not in (None, leader, self.id))
            known, known_leader = self.term, self.leader_id
        if stale:
            self.log.event("LIDER_ANTIGO", f"{via} do nó {leader} com mandato {term}, mas o atual é {known} "
                           f"(líder {known_leader}): recusado", leader=leader, term=term, known_term=known)
            return False
        with self._state:
            changed = self.leader_id != leader
            was_leader = self.is_leader()
            old_term = self.term
            self.leader_id = leader
            self.term = max(self.term, term)
            self._last_heartbeat = time.perf_counter()
        if changed:
            self.log.event("NOVO_LIDER", f"líder agora é o nó {leader} (mandato {term})"
                           + ("; deixo de ser líder" if was_leader else ""), leader=leader, term=term)
        elif term > old_term:
            self.log.event("MANDATO_ATUALIZADO", f"líder {leader} agora no mandato {term}", leader=leader, term=term)
        self.election.on_coordinator()
        return True

    # ------------------------------------------------------------------ laços em segundo plano
    def _heartbeat_loop(self) -> None:
        while not self.stopping.wait(self.params.heartbeat_interval):
            if self.is_leader():
                self._send_heartbeats()
            elif not self.election.running:
                silent = time.perf_counter() - self._last_heartbeat
                if self.leader_id is None or silent > self.params.leader_timeout:
                    who = f"líder {self.leader_id}" if self.leader_id is not None else "nenhum líder"
                    self.election.start(f"{who} sem heartbeat há {silent:.1f} s")

    def _send_heartbeats(self) -> None:
        with self._state:                       # foto do estado: só manda heartbeat do mandato que lidera
            if not self.is_leader():
                return
            term = self.term
        alive_snapshot = sorted(self.alive_peers())

        def send(p):
            if not self.is_leader() or self.term != term:
                return p, None
            h = self.header()
            try:
                ack = self.stub(p, "cluster").Heartbeat(
                    pb.HeartbeatMsg(header=h, leader_id=self.id, term=term, alive=alive_snapshot),
                    timeout=self.params.rpc_timeout)
                self.on_receive(ack.header)
                return p, ack
            except grpc.RpcError:
                return p, None
        acks = dict(self._bcast.map(send, sorted(self.peers)))
        for p, ack in acks.items():
            if ack is not None and not ack.accepted and ack.known_term > term and ack.known_leader != self.id:
                self.step_down(ack.known_term, ack.known_leader, f"heartbeat recusado pelo nó {p}")
                return
        results = {p: ack is not None for p, ack in acks.items()}
        if not self.is_leader():
            return
        with self._state:
            before = set(self._alive)
            self._alive = {p for p, ok in results.items() if ok}
            up, down = self._alive - before, before - self._alive
        for p in sorted(up):
            self.log.event("NO_ATIVO", f"nó {p} respondeu ao heartbeat", peer=p)
        for p in sorted(down):
            self.log.event("NO_INATIVO", f"nó {p} não respondeu ao heartbeat", peer=p)

    def _berkeley_loop(self) -> None:
        while not self.stopping.wait(self.params.sync_period):
            if self.is_leader():
                try:
                    self.berkeley.run_round()
                except Exception as e:  # nunca derruba o nó por causa da sincronização
                    self.log.event("ERRO_BERKELEY", repr(e))

    def start(self) -> None:
        self.log.event("NO_INICIADO", f"relógio: deriva {self.clock.drift_ppm:+.0f} ppm; "
                       f"pares: {sorted(self.peers)}", drift_ppm=self.clock.drift_ppm)
        threading.Thread(target=self._heartbeat_loop, daemon=True, name="heartbeat").start()
        threading.Thread(target=self._berkeley_loop, daemon=True, name="berkeley").start()
        # Bully: todo nó que (re)inicia convoca uma eleição
        threading.Timer(random.uniform(0.2, 0.6), self._startup_election).start()

    def _startup_election(self) -> None:
        # se nesse meio-tempo já chegou um COORDENADOR de id maior (ou eu mesmo já venci), não precisa
        if self.leader_id is not None and self.leader_id >= self.id:
            return
        self.election.start("nó iniciado")


# ====================================================================== serviços gRPC
class ClusterService(rpc.ClusterServicer):
    def __init__(self, node: Node):
        self.n = node

    def Election(self, req, ctx):
        L = self.n.on_receive(req.header)
        self.n.log.event("ELEICAO_RECEBIDA", f"do nó {req.candidate_id}; respondo OK", lamport=L,
                         candidate=req.candidate_id)
        ok = self.n.election.on_election(req.candidate_id)
        return pb.ElectionReply(header=self.n.header(), ok=ok)

    def Coordinator(self, req, ctx):
        L = self.n.on_receive(req.header)
        self.n.log.event("COORDENADOR_RECEBIDO", f"nó {req.leader_id} anuncia liderança (mandato {req.term})",
                         lamport=L, leader=req.leader_id, term=req.term)
        known, known_leader = self.n.term, self.n.leader_id   # ANTES de aceitar o novo líder
        ok = self.n.accept_leader(req.leader_id, req.term, "COORDENADOR")
        return pb.CoordinatorAck(header=self.n.header(), known_term=known, accepted=ok,
                                 known_leader=-1 if known_leader is None else known_leader)

    def Heartbeat(self, req, ctx):
        self.n.on_receive(req.header)
        ok = self.n.accept_leader(req.leader_id, req.term, "HEARTBEAT")
        lid = self.n.leader_id
        return pb.CoordinatorAck(header=self.n.header(), known_term=self.n.term, accepted=ok,
                                 known_leader=-1 if lid is None else lid)

    def GetLeader(self, req, ctx):
        self.n.on_receive(req.header)
        lid = self.n.leader_id
        addr = self.n.cfg.nodes.get(lid, "") if lid is not None else ""
        return pb.LeaderInfo(header=self.n.header(), leader_id=-1 if lid is None else lid,
                             address=addr, term=self.n.term)

    def GetStatus(self, req, ctx):
        self.n.on_receive(req.header)
        n = self.n
        return pb.NodeStatus(header=n.header(), node_id=n.id, leader_id=-1 if n.leader_id is None else n.leader_id,
                             term=n.term, role=n.role(), clock=n.clock.now(), lamport=n.lamport.value,
                             windows_processed=n.windows_processed, alive=sorted(n.alive_peers()))


class ClockService(rpc.ClockServicer):
    def __init__(self, node: Node):
        self.n = node

    def GetTime(self, req, ctx):
        self.n.on_receive(req.header)
        return pb.TimeReply(header=self.n.header(), node_time=self.n.clock.now())

    def AdjustTime(self, req, ctx):
        L = self.n.on_receive(req.header)
        before = self.n.clock.now()
        mode = self.n.clock.adjust(req.delta)
        self.n.log.event("RELOGIO_AJUSTADO", f"rodada {req.round}: {req.delta*1000:+.1f} ms ({mode})",
                         lamport=L, round=req.round, delta=req.delta, mode=mode, before=before)
        return pb.Ack(header=self.n.header())


class WorkerService(rpc.WorkerServicer):
    def __init__(self, node: Node):
        self.n = node

    def AnalyzeWindow(self, req, ctx):
        n = self.n
        L = n.on_receive(req.header)
        if req.term < n.term:
            # fencing: tarefa despachada por um líder de mandato antigo
            n.log.event("TAREFA_RECUSADA", f"{req.call_id} janela {req.window_idx}: mandato {req.term} "
                        f"< {n.term}", lamport=L, call=req.call_id, win=req.window_idx, term=req.term)
            ctx.abort(grpc.StatusCode.FAILED_PRECONDITION, f"mandato {req.term} caducou (atual: {n.term})")
        n.log.event("TAREFA_RECEBIDA", f"{req.call_id} janela {req.window_idx} (tentativa {req.attempt})",
                    lamport=L, call=req.call_id, win=req.window_idx, attempt=req.attempt)
        started = n.clock.now()
        if n.inject_delay_ms:
            time.sleep(n.inject_delay_ms / 1000)      # só para testes de prazo/falha
        p, speech = n.detector.score(pcm16_to_float(req.pcm16), req.sample_rate)
        if n.model_cost_ms:                 # análise de desempenho: emula um modelo mais pesado
            if n.model_mode == "espera":
                wait_model(n.model_cost_ms, n._model_lock)
            else:
                burn_cpu(n.model_cost_ms)
        finished = n.clock.now()
        with n._state:
            n.windows_processed += 1
        h = n.header()
        n.log.event("RESULTADO_ENVIADO", f"{req.call_id} janela {req.window_idx}: P(sintética)={p:.2f}",
                    lamport=h.lamport, call=req.call_id, win=req.window_idx, p=p, speech=speech)
        return pb.WindowResult(header=h, call_id=req.call_id, window_idx=req.window_idx, speech=speech,
                               p_spoof=p, started_ts=started, finished_ts=finished)


class CallAnalysisService(rpc.CallAnalysisServicer):
    def __init__(self, node: Node):
        self.n = node

    def StreamCall(self, request_iterator, ctx):
        yield from self.n.coordinator.stream_call(request_iterator, ctx)


# ====================================================================== main
def main() -> None:
    ap = argparse.ArgumentParser(description="Nó de análise do Sentinela")
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--cluster", default="cluster.json")
    ap.add_argument("--model", default=os.path.join(os.path.dirname(__file__), "..", "models", "detector.npz"))
    ap.add_argument("--log-dir", default="logs")
    ap.add_argument("--clock-offset", type=float, default=None,
                    help="deslocamento inicial do relógio simulado em s (padrão: sorteado em ±3 s)")
    ap.add_argument("--clock-drift-ppm", type=float, default=None,
                    help="deriva do relógio simulado em ppm (padrão: sorteada em ±800 ppm)")
    ap.add_argument("--no-clock-skew", action="store_true", help="usa o relógio real, sem simulação")
    ap.add_argument("--inject-delay-ms", type=float, default=0.0, help="atraso artificial por janela (testes)")
    ap.add_argument("--quiet", action="store_true", help="não imprime eventos por janela no terminal")
    ap.add_argument("--drop-rate", type=float, default=0.0,
                    help="fração das mensagens de outros nós descartada ao chegar (teste de rede com perda)")
    ap.add_argument("--replication", choices=["sync", "async", "off"], default=None,
                    help="sobrescreve replication_mode do cluster.json")
    ap.add_argument("--model-cost-ms", type=float, default=0.0,
                    help="custo extra por janela, emulando um modelo mais pesado (análise de desempenho)")
    ap.add_argument("--model-mode", choices=["cpu", "espera"], default="cpu",
                    help="cpu: o custo ocupa um núcleo; espera: o custo roda num recurso próprio da máquina "
                         "(emula workers em máquinas independentes)")
    a = ap.parse_args()

    cfg = ClusterConfig.load(a.cluster)
    if a.id not in cfg.nodes:
        raise SystemExit(f"id {a.id} não está em {a.cluster}")
    rng = random.Random(a.id * 7919)
    offset = 0.0 if a.no_clock_skew else (a.clock_offset if a.clock_offset is not None else rng.uniform(-3, 3))
    drift = 0.0 if a.no_clock_skew else (a.clock_drift_ppm if a.clock_drift_ppm is not None else rng.uniform(-800, 800))
    if a.replication:
        cfg.params.replication_mode = a.replication
    faults = FaultInjector(drop_rate=a.drop_rate, seed=a.id)
    node = Node(a.id, cfg, PhysicalClock(offset, drift), Detector(a.model), a.log_dir, a.inject_delay_ms, a.quiet,
                faults, a.model_cost_ms, a.model_mode)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=64),
                         interceptors=[FaultServerInterceptor(faults)],
                         options=[("grpc.max_receive_message_length", 8 * 1024 * 1024)])
    rpc.add_ClusterServicer_to_server(ClusterService(node), server)
    rpc.add_ClockServicer_to_server(ClockService(node), server)
    rpc.add_WorkerServicer_to_server(WorkerService(node), server)
    rpc.add_CallAnalysisServicer_to_server(CallAnalysisService(node), server)
    rpc.add_ReplicaServicer_to_server(ReplicaService(node), server)
    rpc.add_FaultServicer_to_server(FaultService(node), server)
    port = cfg.nodes[a.id].rsplit(":", 1)[1]
    server.add_insecure_port(f"0.0.0.0:{port}")
    server.start()
    node.start()

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    while not stop.wait(0.5):      # com prazo: no Windows um wait() sem prazo ignora o Ctrl+C
        pass
    node.stopping.set()
    node.log.event("NO_ENCERRADO", "desligando")
    server.stop(grace=0.5)


if __name__ == "__main__":
    main()
