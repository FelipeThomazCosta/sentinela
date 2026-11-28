"""Configuração do cluster (cluster.json) e parâmetros dos algoritmos."""
from __future__ import annotations

import json
from dataclasses import dataclass, fields


@dataclass
class Params:
    # --- detecção de falhas / eleição (Bully)
    heartbeat_interval: float = 1.0     # s entre heartbeats do líder
    leader_timeout: float = 3.0         # s sem heartbeat -> seguidor suspeita do líder e inicia eleição
    election_timeout: float = 1.0       # s esperando "OK" dos nós de id maior
    coordinator_timeout: float = 4.0    # s esperando o "COORDENADOR" depois de receber OK
    rpc_timeout: float = 1.0            # prazo (deadline) das RPCs de controle
    # --- Berkeley
    sync_period: float = 5.0            # s entre rodadas de sincronização
    max_rtt: float = 0.5                # leituras com RTT maior são descartadas
    outlier_threshold: float = 5.0      # s; relógios mais distantes que isso da mediana não entram na média
    # --- processamento das janelas
    window_s: float = 1.0               # tamanho da janela de análise
    hop_s: float = 0.5                  # salto entre janelas (50% de sobreposição)
    chunk_s: float = 0.2                # duração de cada pedaço enviado pela central
    window_deadline: float = 2.0        # prazo para um worker devolver o resultado
    max_attempts: int = 3               # tentativas por janela antes de processar no próprio líder
    # --- agregação do risco
    risk_windows: int = 8               # média das últimas N janelas com fala (~4,5 s de conversa)
    suspect_threshold: float = 0.5
    alert_threshold: float = 0.7
    min_windows_alert: int = 4          # nº mínimo de janelas com fala para emitir ALERTA
    # --- controle de réplicas (Entrega 2)
    replication_mode: str = "sync"      # sync | async | off
    replication_acks: int = 1           # confirmações de backup exigidas antes do veredito (modo sync)
    replication_timeout: float = 0.3    # s esperando as confirmações


@dataclass
class ClusterConfig:
    nodes: dict[int, str]               # id -> "host:porta"
    params: Params

    @classmethod
    def load(cls, path: str) -> "ClusterConfig":
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
        nodes = {int(k): v for k, v in raw["nodes"].items()}
        known = {f.name for f in fields(Params)}
        params = Params(**{k: v for k, v in raw.get("params", {}).items() if k in known})
        return cls(nodes=nodes, params=params)
