"""
Central telefônica simulada (cliente do cluster).

Lê um WAV (8 kHz, mono) e o transmite ao líder em pedaços de 200 ms NO RITMO REAL
da conversa, por streaming gRPC bidirecional. A cada janela analisada recebe um
veredito (NORMAL / SUSPEITA / ALERTA) e mede a latência de ponta a ponta:

    latência = instante do veredito - instante em que o último áudio da janela foi capturado

Ambos os instantes são lidos no relógio da PRÓPRIA central, então a medida não
depende de sincronização entre máquinas.

Falha do líder: a central consulta os nós (GetLeader) até achar o novo líder, reconecta
e reenvia o áudio a partir da primeira janela que ainda não teve veredito. O áudio
capturado durante a troca fica em buffer: nada da conversa é perdido.

Uso:
  python -m sentinela.gateway --call calls/chamada_golpe_clone_theo.wav
  (opcionais: --cluster cluster.json --speed 1.0 --summary-out resumo.json)
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import threading
import time
import uuid

import grpc
import numpy as np
import soundfile as sf

from .clocks import LamportClock, PhysicalClock
from .config import ClusterConfig
from .eventlog import EventLog
from .pb import sentinela_pb2 as pb
from .pb import sentinela_pb2_grpc as rpc

LEVEL = {pb.NORMAL: "NORMAL", pb.SUSPEITA: "SUSPEITA", pb.ALERTA: "ALERTA"}
COLOR = {pb.NORMAL: "\033[32m", pb.SUSPEITA: "\033[33m", pb.ALERTA: "\033[1;31m"}
RESET = "\033[0m"
GATEWAY_ID = 0


class Gateway:
    def __init__(self, cfg: ClusterConfig, wav_path: str, call_id: str | None = None,
                 speed: float = 1.0, log_dir: str = "logs", color: bool = True, verbose: bool = True):
        audio, sr = sf.read(wav_path, dtype="int16")
        if audio.ndim > 1:
            audio = audio[:, 0]
        if sr != 8000:
            raise SystemExit(f"{wav_path}: esperado 8000 Hz (telefonia), encontrado {sr} Hz")
        self.cfg, self.sr, self.speed = cfg, sr, speed
        self.call_id = call_id or f"{os.path.splitext(os.path.basename(wav_path))[0]}-{uuid.uuid4().hex[:4]}"
        self.chunk = int(cfg.params.chunk_s * sr)
        self.hop = int(cfg.params.hop_s * sr)
        self.chunks = [audio[i:i + self.chunk] for i in range(0, len(audio), self.chunk)]
        self.chunks[-1] = np.pad(self.chunks[-1], (0, self.chunk - len(self.chunks[-1])))
        self.duration = len(audio) / sr
        self.lamport = LamportClock()
        self.clock = PhysicalClock()          # a central usa o relógio real, sem simulação
        self.log = EventLog(GATEWAY_ID, self.clock, self.lamport, log_dir, name="central",
                            quiet={"VEREDITO_RECEBIDO"})
        self.color = color and sys.stdout.isatty()
        self.verbose = verbose
        if not verbose:
            self.log.quiet |= {"CHAMADA_INICIO", "CONECTADO", "CHAMADA_FIM"}

        self._captured_at: dict[int, float] = {}   # seq -> instante de captura (monotônico)
        self._cv = threading.Condition()
        self.verdicts: dict[int, tuple[pb.Verdict, float]] = {}   # janela -> (veredito, latência s)
        self.failovers: list[dict] = []
        self.t0 = 0.0

    # ------------------------------------------------------------------ "microfone"
    def _capture(self) -> None:
        """Libera os pedaços no ritmo real da conversa (como uma ligação de verdade)."""
        self.t0 = time.perf_counter()
        for seq in range(len(self.chunks)):
            target = self.t0 + (seq + 1) * self.chunk / self.sr / self.speed
            time.sleep(max(0.0, target - time.perf_counter()))
            with self._cv:
                self._captured_at[seq] = time.perf_counter()
                self._cv.notify_all()

    def _chunks_from(self, first_seq: int):
        for seq in range(first_seq, len(self.chunks)):
            with self._cv:
                self._cv.wait_for(lambda: seq in self._captured_at)
            yield pb.AudioChunk(
                header=pb.Header(sender_id=GATEWAY_ID, lamport=self.lamport.tick(), phys_ts=self.clock.now()),
                call_id=self.call_id, seq=seq, sample_rate=self.sr, pcm16=self.chunks[seq].tobytes(),
                end_of_call=(seq == len(self.chunks) - 1))

    # ------------------------------------------------------------------ descoberta do líder
    def _ask_leader(self, addr: str) -> pb.LeaderInfo | None:
        try:
            with grpc.insecure_channel(addr) as ch:
                info = rpc.ClusterStub(ch).GetLeader(
                    pb.LeaderQuery(header=pb.Header(sender_id=GATEWAY_ID, lamport=self.lamport.tick())),
                    timeout=0.5)
            self.lamport.update(info.header.lamport)
            return info
        except grpc.RpcError:
            return None

    def _find_leader(self, timeout: float = 30.0) -> tuple[int, str]:
        """Pergunta a qualquer nó quem é o líder e CONFIRMA com o próprio líder.
        A confirmação evita reconectar num líder que acabou de cair: os seguidores
        só percebem a queda depois do timeout de heartbeat."""
        deadline = time.perf_counter() + timeout
        while time.perf_counter() < deadline:
            for nid, addr in random.sample(list(self.cfg.nodes.items()), len(self.cfg.nodes)):
                info = self._ask_leader(addr)
                if info is None or info.leader_id < 0:
                    continue
                confirm = info if info.leader_id == nid else self._ask_leader(info.address)
                if confirm is not None and confirm.leader_id == info.leader_id:
                    return info.leader_id, info.address
            time.sleep(0.3)
        raise SystemExit("nenhum líder encontrado no cluster")

    def _first_missing_seq(self) -> int:
        """Primeiro pedaço necessário para a menor janela ainda sem veredito."""
        idx = 0
        while idx in self.verdicts:
            idx += 1
        return (idx * self.hop) // self.chunk

    # ------------------------------------------------------------------ chamada
    def run(self) -> dict:
        threading.Thread(target=self._capture, daemon=True).start()
        self.log.event("CHAMADA_INICIO", f"{self.call_id}: {self.duration:.1f} s de áudio", call=self.call_id)
        first_seq, done = 0, False
        while not done:
            leader, addr = self._find_leader()
            if self.failovers and "reconnected_at" not in self.failovers[-1]:
                fo = self.failovers[-1]
                fo.update(reconnected_at=time.perf_counter() - self.t0, new_leader=leader)
                self.log.event("RECONECTADO", f"novo líder: nó {leader} após {fo['reconnected_at'] - fo['at']:.1f} s; "
                               f"reenviando a partir do pedaço {first_seq}", leader=leader, from_seq=first_seq)
            else:
                self.log.event("CONECTADO", f"líder: nó {leader} ({addr})", leader=leader)
            channel = grpc.insecure_channel(addr)
            try:
                for v in rpc.CallAnalysisStub(channel).StreamCall(self._chunks_from(first_seq)):
                    self._on_verdict(v)
                done = True
            except grpc.RpcError as e:
                at = time.perf_counter() - self.t0
                self.failovers.append({"at": at, "old_leader": leader, "code": e.code().name})
                self.log.event("FALHA_LIDER", f"conexão com o líder {leader} perdida ({e.code().name}: "
                               f"{e.details()}) aos {at:.1f} s da chamada", leader=leader, code=e.code().name)
                first_seq = self._first_missing_seq()
            finally:
                channel.close()
        return self.summary()

    def _on_verdict(self, v: pb.Verdict) -> None:
        now = time.perf_counter()
        L = self.lamport.update(v.header.lamport)
        if v.window_idx in self.verdicts:         # duplicado após troca de líder
            return
        latency = now - self._captured_at.get(v.last_chunk_seq, now)
        self.verdicts[v.window_idx] = (v, latency)
        self.log.event("VEREDITO_RECEBIDO", lamport=L, call=v.call_id, win=v.window_idx, level=LEVEL[v.level],
                       risk=v.risk, worker=v.worker_id, leader=v.leader_id, latency_ms=latency * 1000)
        if not self.verbose:
            return
        t = (v.window_idx * self.hop) / self.sr + 1.0
        bar = "█" * int(round(v.risk * 10)) + "·" * (10 - int(round(v.risk * 10)))
        score = f"P={v.window_score:.2f}" if v.speech else "silêncio"
        lvl = LEVEL[v.level]
        if self.color:
            lvl = f"{COLOR[v.level]}{lvl:<8s}{RESET}"
        print(f"  [{t:5.1f} s] janela {v.window_idx:3d} | nó {v.worker_id} (líder {v.leader_id}) | {score:<8s} | "
              f"risco {v.risk:.2f} {bar} | {lvl:<8s} | latência {latency * 1000:5.0f} ms", flush=True)

    def summary(self) -> dict:
        items = [self.verdicts[k] for k in sorted(self.verdicts)]
        lat = np.array([l for _, l in items]) * 1000
        alert_t = next(((v.window_idx * self.hop) / self.sr + 1.0 for v, _ in items if v.level == pb.ALERTA), None)
        workers: dict[int, int] = {}
        for v, _ in items:
            workers[v.worker_id] = workers.get(v.worker_id, 0) + 1
        s = {
            "call_id": self.call_id, "duration_s": self.duration, "windows": len(items),
            "speech_windows": sum(v.speech for v, _ in items),
            "max_risk": max((v.risk for v, _ in items), default=0.0),
            "final_level": LEVEL[items[-1][0].level] if items else None,
            "first_alert_at_s": alert_t,
            "latency_ms": {"p50": float(np.percentile(lat, 50)), "p95": float(np.percentile(lat, 95)),
                           "max": float(lat.max())} if len(lat) else None,
            "windows_per_worker": {str(k): v for k, v in sorted(workers.items())},
            "failovers": self.failovers,
        }
        self.log.event("CHAMADA_FIM", f"{self.call_id}: {s['windows']} janelas, nível final {s['final_level']}",
                       **{k: v for k, v in s.items() if k != "call_id"}, call=self.call_id)
        return s


def main() -> None:
    ap = argparse.ArgumentParser(description="Central telefônica simulada do Sentinela")
    ap.add_argument("--call", required=True, help="arquivo WAV 8 kHz mono")
    ap.add_argument("--cluster", default="cluster.json")
    ap.add_argument("--call-id", default=None)
    ap.add_argument("--speed", type=float, default=1.0, help="1.0 = tempo real; 2.0 = duas vezes mais rápido")
    ap.add_argument("--log-dir", default="logs")
    ap.add_argument("--summary-out", default=None)
    a = ap.parse_args()
    gw = Gateway(ClusterConfig.load(a.cluster), a.call, a.call_id, a.speed, a.log_dir)
    print(f"Chamada {gw.call_id} ({gw.duration:.1f} s) — enviando em tempo real...", flush=True)
    s = gw.run()
    lat = s["latency_ms"] or {}
    print("\n=== Resumo da chamada ===")
    print(f"  nível final: {s['final_level']}   risco máximo: {s['max_risk']:.2f}   "
          f"1º ALERTA: {('%.1f s' % s['first_alert_at_s']) if s['first_alert_at_s'] else 'nunca'}")
    print(f"  janelas: {s['windows']} ({s['speech_windows']} com fala)   por nó: {s['windows_per_worker']}")
    if lat:
        print(f"  latência ponta a ponta: mediana {lat['p50']:.0f} ms | p95 {lat['p95']:.0f} ms | máx {lat['max']:.0f} ms")
    for fo in s["failovers"]:
        print(f"  troca de líder: nó {fo['old_leader']} caiu aos {fo['at']:.1f} s -> nó {fo.get('new_leader')} "
              f"assumiu aos {fo.get('reconnected_at', float('nan')):.1f} s")
    if a.summary_out:
        with open(a.summary_out, "w", encoding="utf-8") as f:
            json.dump(s, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
