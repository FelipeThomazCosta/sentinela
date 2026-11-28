"""
Log de eventos de cada nó.

Cada evento é gravado em duas formas:
  - uma linha legível no terminal (para acompanhar a demonstração);
  - uma linha JSON em logs/node-<id>.jsonl (para análise posterior: ordenação por
    Lamport, latências, rodadas de Berkeley, gráficos do relatório).

Campos de tempo em cada evento JSON:
  lamport : relógio lógico do nó no evento
  phys    : relógio físico SIMULADO do nó (o que o sistema "enxerga")
  real    : relógio do sistema operacional (verdade de referência; só é comparável
            entre nós quando todos rodam na mesma máquina — usado nos experimentos)
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime

from .clocks import LamportClock, PhysicalClock


class EventLog:
    def __init__(self, node_id: int, clock: PhysicalClock, lamport: LamportClock,
                 log_dir: str = "logs", quiet: set[str] | None = None, name: str | None = None):
        self.node_id = node_id
        self.clock = clock
        self.lamport = lamport
        self.quiet = quiet or set()
        self._lock = threading.Lock()
        os.makedirs(log_dir, exist_ok=True)
        self._f = open(os.path.join(log_dir, f"{name or f'node-{node_id}'}.jsonl"), "a", buffering=1, encoding="utf-8")
        self._tag = name or f"nó {node_id}"

    def event(self, kind: str, msg: str = "", lamport: int | None = None, **fields) -> None:
        """Registra um evento. Se `lamport` não for dado, é um evento local (tick)."""
        L = self.lamport.tick() if lamport is None else lamport
        phys = self.clock.now()
        rec = {"node": self.node_id, "event": kind, "lamport": L, "phys": phys, "real": time.time(), **fields}
        line = json.dumps(rec, ensure_ascii=False)
        with self._lock:
            self._f.write(line + "\n")
            if kind not in self.quiet:
                hhmmss = datetime.fromtimestamp(phys).strftime("%H:%M:%S.%f")[:-3]
                print(f"[{self._tag} | L={L:<5d}| {hhmmss}] {kind:<16s} {msg}", file=sys.stdout, flush=True)
