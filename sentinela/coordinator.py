"""
Papel de COORDENADOR das chamadas (só ativo no líder).

Fluxo de uma chamada:
  central --(AudioChunk, 200 ms)--> líder  : streaming gRPC bidirecional
  líder monta janelas de 1 s com salto de 0,5 s (unidades de trabalho independentes)
  líder --(WindowTask)--> worker escolhido  : RPC unária com prazo (deadline)
  worker --(WindowResult: P(sintética))--> líder
  líder agrega o risco da chamada e devolve --(Verdict)--> central, em tempo real

Tratamento de falhas de comunicação com os workers:
  - toda RPC tem deadline; se o worker não responde, o líder REENVIA a janela para outro worker;
  - worker inalcançável (UNAVAILABLE: caiu / rede fora): sai da lista de vivos até voltar a
    responder aos heartbeats;
  - worker lento (DEADLINE_EXCEEDED: responde heartbeat mas estoura o prazo): fica de
    QUARENTENA por 2, 4, 8... até 30 s sem receber janelas; depois recebe uma janela de
    teste e, se acertar o prazo, a quarentena é zerada;
  - depois de `max_attempts` falhas, o próprio líder processa a janela (degradação graciosa).
"""
from __future__ import annotations

import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Iterator

import grpc
import numpy as np

from .detector import pcm16_to_float
from .pb import sentinela_pb2 as pb

if TYPE_CHECKING:
    from .node import Node

LEVEL_NAME = {pb.NORMAL: "NORMAL", pb.SUSPEITA: "SUSPEITA", pb.ALERTA: "ALERTA"}


class CallSession:
    """Estado de UMA chamada no líder: buffer de áudio, janelas e risco agregado."""

    def __init__(self, call_id: str, sample_rate: int, params):
        self.call_id = call_id
        self.sr = sample_rate
        self.win = int(params.window_s * sample_rate)
        self.hop = int(params.hop_s * sample_rate)
        self.chunk = int(params.chunk_s * sample_rate)
        self.params = params
        self.buf = np.zeros(0, dtype="<i2")
        self.buf_start = None          # posição absoluta (em amostras) de buf[0]
        self.next_win = None           # início absoluto da próxima janela
        self.lock = threading.Lock()
        self.scores: dict[int, float] = {}   # janela -> P(sintética), só janelas com fala
        self.level = pb.NORMAL
        self.alerted = False

    def add_chunk(self, seq: int, pcm: bytes) -> list[tuple[int, bytes, int]]:
        """Acrescenta um pedaço; devolve as janelas completas [(idx, pcm, último seq)]."""
        samples = np.frombuffer(pcm, dtype="<i2")
        pos = seq * self.chunk                     # posição absoluta do pedaço na chamada
        if self.buf_start is None or pos > self.buf_start + len(self.buf):
            # início da sessão (ou retomada após troca de líder): alinha a próxima janela
            self.buf_start, self.buf = pos, samples.copy()
            self.next_win = -(-pos // self.hop) * self.hop
        else:
            end = self.buf_start + len(self.buf)
            if pos + len(samples) <= end:          # pedaço repetido (reenvio da central)
                return []
            self.buf = np.concatenate([self.buf, samples[end - pos:]])
        out = []
        while self.next_win + self.win <= self.buf_start + len(self.buf):
            a = self.next_win - self.buf_start
            last_seq = (self.next_win + self.win - 1) // self.chunk
            out.append((self.next_win // self.hop, self.buf[a: a + self.win].tobytes(), last_seq))
            self.next_win += self.hop
        cut = self.next_win - self.buf_start       # descarta o que nenhuma janela futura usa
        if cut > 0:
            self.buf, self.buf_start = self.buf[cut:], self.buf_start + cut
        return out

    def update_risk(self, idx: int, speech: bool, p: float) -> tuple[float, int, bool]:
        """Risco = média das últimas N janelas com fala (independe da ordem de chegada)."""
        with self.lock:
            if speech:
                self.scores[idx] = p
            recent = [self.scores[k] for k in sorted(self.scores)[-self.params.risk_windows:]]
            risk = float(np.mean(recent)) if recent else 0.0
            if risk >= self.params.alert_threshold and len(self.scores) >= self.params.min_windows_alert:
                level = pb.ALERTA
            elif risk >= self.params.suspect_threshold and len(self.scores) >= 2:
                level = pb.SUSPEITA
            else:
                level = pb.NORMAL
            first_alert = level == pb.ALERTA and not self.alerted
            self.alerted |= level == pb.ALERTA
            self.level = level
            return risk, level, first_alert


class CallCoordinator:
    def __init__(self, node: "Node"):
        self.node = node
        self.params = node.params
        self._pool = ThreadPoolExecutor(max_workers=32, thread_name_prefix="janelas")
        self._inflight: dict[int, int] = {}     # worker -> janelas em andamento
        self._inflight_lock = threading.Lock()
        self._rr = 0
        self._quarantine: dict[int, tuple[float, int]] = {}   # worker -> (até quando, nº de estouros)

    # ---------------------------------------------------------------- escolha do worker
    def _pick_worker(self, exclude: set[int]) -> int | None:
        """Menor carga entre os vivos (empate: rodízio). None = ninguém disponível."""
        now = time.perf_counter()
        with self._inflight_lock:
            quarantined = {w for w, (until, _) in self._quarantine.items() if until > now}
        candidates = sorted(set(self.node.alive_peers()) - exclude - quarantined)
        if not candidates:
            return None
        with self._inflight_lock:
            self._rr += 1
            best = min(candidates, key=lambda w: (self._inflight.get(w, 0),
                                                  (candidates.index(w) - self._rr) % len(candidates)))
            self._inflight[best] = self._inflight.get(best, 0) + 1
        return best

    def _release(self, worker: int) -> None:
        with self._inflight_lock:
            self._inflight[worker] = max(0, self._inflight.get(worker, 1) - 1)

    def _too_slow(self, worker: int) -> float:
        with self._inflight_lock:
            strikes = self._quarantine.get(worker, (0.0, 0))[1] + 1
            period = min(30.0, 2.0 ** strikes)
            self._quarantine[worker] = (time.perf_counter() + period, strikes)
        return period

    def _on_time(self, worker: int) -> None:
        with self._inflight_lock:
            if self._quarantine.pop(worker, None) is not None:
                self.node.log.event("QUARENTENA_FIM", f"nó {worker} voltou a cumprir o prazo", worker=worker)

    # ---------------------------------------------------------------- uma janela
    def _process_window(self, session: CallSession, idx: int, pcm: bytes, last_seq: int) -> pb.Verdict:
        node = self.node
        tried: set[int] = set()
        result, worker, dispatch_ts = None, None, None
        for attempt in range(1, self.params.max_attempts + 1):
            worker = self._pick_worker(tried)
            if worker is None:
                break
            h = node.header()
            dispatch_ts = h.phys_ts
            node.log.event("DESPACHO", f"{session.call_id} janela {idx} -> nó {worker} (tentativa {attempt})",
                           lamport=h.lamport, call=session.call_id, win=idx, worker=worker, attempt=attempt)
            try:
                result = node.stub(worker, "worker").AnalyzeWindow(
                    pb.WindowTask(header=h, call_id=session.call_id, window_idx=idx,
                                  sample_rate=session.sr, pcm16=pcm, attempt=attempt),
                    timeout=self.params.window_deadline)
                L = node.on_receive(result.header)
                node.log.event("RESULTADO", f"{session.call_id} janela {idx} <- nó {worker}: "
                               f"P(sintética)={result.p_spoof:.2f}{'' if result.speech else ' (sem fala)'}",
                               lamport=L, call=session.call_id, win=idx, worker=worker,
                               p=result.p_spoof, speech=result.speech)
                self._on_time(worker)
                break
            except grpc.RpcError as e:
                node.log.event("FALHA_WORKER", f"nó {worker} falhou na janela {idx} ({e.code().name}); reenviando",
                               call=session.call_id, win=idx, worker=worker, code=e.code().name)
                if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                    period = self._too_slow(worker)
                    node.log.event("QUARENTENA", f"nó {worker} lento: sem janelas por {period:.0f} s",
                                   worker=worker, period=period)
                else:
                    node.suspect(worker)
                tried.add(worker)
                result = None
            finally:
                self._release(worker)

        if result is None:          # nenhum worker conseguiu: o líder processa sozinho
            worker = node.id
            started = node.clock.now()
            p, speech = node.detector.score(pcm16_to_float(pcm), session.sr)
            node.log.event("PROCESSO_LOCAL", f"{session.call_id} janela {idx} processada no líder",
                           call=session.call_id, win=idx)
            result = pb.WindowResult(call_id=session.call_id, window_idx=idx, speech=speech, p_spoof=p,
                                     started_ts=started, finished_ts=node.clock.now())
            dispatch_ts = started

        risk, level, first_alert = session.update_risk(idx, result.speech, result.p_spoof)
        h = node.header()
        verdict = pb.Verdict(
            header=h, call_id=session.call_id, window_idx=idx, speech=result.speech,
            window_score=result.p_spoof, risk=risk, level=level, worker_id=worker, leader_id=node.id,
            last_chunk_seq=last_seq,
            network_queue_ms=(result.started_ts - dispatch_ts) * 1000,
            processing_ms=(result.finished_ts - result.started_ts) * 1000)
        node.log.event("VEREDITO", f"{session.call_id} janela {idx}: risco {risk:.2f} -> {LEVEL_NAME[level]}",
                       lamport=h.lamport, call=session.call_id, win=idx, risk=risk, level=LEVEL_NAME[level],
                       worker=worker, net_ms=verdict.network_queue_ms, proc_ms=verdict.processing_ms)
        if first_alert:
            contributing = sorted(session.scores)[-self.params.risk_windows:]
            node.log.event("ALERTA_GOLPE", f"{session.call_id}: provável voz sintética (risco {risk:.2f}) "
                           f"com base nas janelas {contributing}",
                           call=session.call_id, win=idx, risk=risk, based_on=contributing)
        return verdict

    # ---------------------------------------------------------------- streaming da chamada
    def stream_call(self, request_iterator: Iterator[pb.AudioChunk], context) -> Iterator[pb.Verdict]:
        node = self.node
        if not node.is_leader():
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, f"não sou o líder (líder atual: {node.leader_id})")
        out: queue.Queue = queue.Queue()
        DONE = object()
        term = node.term
        state = {"session": None}

        def reader():
            pending = []
            try:
                for chunk in request_iterator:
                    L = node.on_receive(chunk.header)
                    if state["session"] is None:
                        state["session"] = CallSession(chunk.call_id, chunk.sample_rate, self.params)
                        node.log.event("CHAMADA_INICIO", f"{chunk.call_id} (a partir do pedaço {chunk.seq})",
                                       lamport=L, call=chunk.call_id, seq=chunk.seq)
                    for idx, pcm, last_seq in state["session"].add_chunk(chunk.seq, chunk.pcm16):
                        fut = self._pool.submit(self._process_window, state["session"], idx, pcm, last_seq)
                        fut.add_done_callback(lambda f: out.put(f))
                        pending.append(fut)
                    if chunk.end_of_call:
                        break
            except grpc.RpcError:
                pass                            # central desconectou
            for f in pending:
                f.exception()                   # espera as janelas em andamento terminarem
            out.put(DONE)

        threading.Thread(target=reader, daemon=True, name="leitor-chamada").start()
        while True:
            try:
                item = out.get(timeout=0.25)
            except queue.Empty:
                item = None
            if not node.is_leader() or node.term != term:
                context.abort(grpc.StatusCode.UNAVAILABLE, "liderança mudou; reconecte ao novo líder")
            if not context.is_active():
                return
            if item is DONE:
                s = state["session"]
                if s is not None:
                    node.log.event("CHAMADA_FIM", f"{s.call_id}: nível final {LEVEL_NAME[s.level]}",
                                   call=s.call_id, level=LEVEL_NAME[s.level])
                return
            if item is not None:
                if item.exception() is not None:
                    node.log.event("ERRO_JANELA", repr(item.exception()))
                    continue
                yield item.result()
