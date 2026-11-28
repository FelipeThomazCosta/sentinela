"""
Relógios de cada nó.

PhysicalClock: relógio físico SIMULADO. Num laboratório, as máquinas costumam estar
sincronizadas por NTP (erro de poucos ms) e todas as instâncias numa mesma máquina
compartilham o mesmo relógio. Para que o algoritmo de Berkeley tenha o que corrigir,
cada nó roda com um relógio próprio que:
  - começa deslocado (offset, em segundos) e
  - anda mais rápido ou mais devagar que o real (deriva, em ppm),
exatamente como um oscilador de quartzo imperfeito.

As correções seguem a política do NTP:
  - |delta| >= 128 ms -> "step": salta direto para o valor correto;
  - |delta| <  128 ms -> "slew": acelera/desacelera o relógio até absorver a diferença,
    sem nunca fazê-lo voltar no tempo (timestamps de log continuam crescentes).

LamportClock: relógio lógico de Lamport (1978).
  - evento local / envio:  L = L + 1
  - recebimento de msg m:  L = max(L, m.L) + 1
"""
from __future__ import annotations

import threading
import time

STEP_THRESHOLD = 0.128    # s, mesmo limiar padrão do NTP
SLEW_RATE = 0.05          # durante o slew o relógio anda 5% mais rápido/devagar


class PhysicalClock:
    def __init__(self, offset: float = 0.0, drift_ppm: float = 0.0):
        self._lock = threading.Lock()
        self._rate = 1.0 + drift_ppm * 1e-6
        self._anchor_mono = time.perf_counter()
        self._anchor_value = time.time() + offset
        self._slew_end_mono = self._anchor_mono   # até quando o slew está ativo
        self._slew_sign = 0                       # +1 acelerando, -1 desacelerando
        self.drift_ppm = drift_ppm

    def _read(self, mono: float) -> float:
        value = self._anchor_value
        dt = mono - self._anchor_mono
        if self._slew_sign and self._slew_end_mono > self._anchor_mono:
            slewing = min(dt, self._slew_end_mono - self._anchor_mono)
            value += slewing * self._rate * (1 + self._slew_sign * SLEW_RATE)
            dt -= slewing
        return value + dt * self._rate

    def now(self) -> float:
        with self._lock:
            return self._read(time.perf_counter())

    def adjust(self, delta: float) -> str:
        """Aplica uma correção de `delta` segundos. Retorna 'step' ou 'slew'."""
        with self._lock:
            mono = time.perf_counter()
            current = self._read(mono)
            self._anchor_mono = mono
            if abs(delta) >= STEP_THRESHOLD:
                self._anchor_value = current + delta
                self._slew_sign = 0
                return "step"
            self._anchor_value = current
            self._slew_sign = 1 if delta > 0 else -1
            # tempo real necessário para absorver |delta| com a taxa de slew
            self._slew_end_mono = mono + abs(delta) / (self._rate * SLEW_RATE)
            return "slew"


class LamportClock:
    def __init__(self):
        self._lock = threading.Lock()
        self._value = 0

    def tick(self) -> int:
        """Evento local ou envio de mensagem."""
        with self._lock:
            self._value += 1
            return self._value

    def update(self, received: int) -> int:
        """Recebimento de mensagem com carimbo `received`."""
        with self._lock:
            self._value = max(self._value, received) + 1
            return self._value

    @property
    def value(self) -> int:
        with self._lock:
            return self._value
