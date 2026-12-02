# Sentinela

Detecção distribuída de voz sintética em chamadas telefônicas, em tempo real.

Trabalho prático de Computação Distribuída, PUC Minas, 2026.2.
Felipe Thomaz, Raphael Rezende Reis e Yuri Martins.

Relatório: [relatorio/relatorio_final.pdf](relatorio/relatorio_final.pdf)

## Funcionamento

Uma central telefônica envia o áudio da chamada para um cluster de nós. O líder divide o áudio em janelas de 1 s e distribui as janelas entre os nós. Cada nó roda o detector e devolve uma probabilidade. O líder agrega o risco e responde à central com `NORMAL`, `SUSPEITA` ou `ALERTA`. O estado de cada chamada é replicado nos outros nós, então se o líder cair outro nó continua a chamada de onde parou.

| Requisito | Arquivo |
|---|---|
| RPC (gRPC) | `proto/sentinela.proto` |
| Eleição de líder (Bully) | `sentinela/election.py` |
| Relógios físicos (Berkeley) | `sentinela/berkeley.py`, `sentinela/clocks.py` |
| Relógios lógicos (Lamport) | `sentinela/clocks.py` |
| Tratamento de falhas | `sentinela/coordinator.py`, `sentinela/faults.py` |
| Controle de réplicas | `sentinela/replication.py` |
| Análise de desempenho | `tools/bench.py`, `experimentos/desempenho/` |

## Instalação

Python 3.10 ou superior.

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
source .venv/bin/activate       # Linux/Mac
pip install -r requirements.txt
python -m unittest
```

## Execução

Em um terminal, sobe 4 nós com o console de falhas:

```bash
python tools/cluster_local.py --quiet
```

Em outro terminal, envia uma chamada:

```bash
python -m sentinela.gateway --call calls/chamada_golpe_clone_theo.wav
```

Comandos do console:

| Comando | Efeito |
|---|---|
| `d 4` | derruba o nó 4 |
| `r 4` | religa o nó 4 |
| `i 4 7` | isola o nó 4 por 7 s |
| `p 2 0.2` | nó 2 perde 20% das mensagens |
| `s` | mostra o estado dos nós |
| `q` | encerra |

Para rodar sem réplicas: `python tools/cluster_local.py --quiet --replication off`

Para rodar em várias máquinas, copie `cluster_lan.example.json` para `cluster_lan.json`, preencha os IPs e use `--cluster cluster_lan.json` no nó e na central. A porta 50051 precisa estar liberada.

## Experimentos

```bash
python tools/run_scenario.py <cenario>
python tools/summarize_faults.py
python tools/bench.py escala --cost-ms 20 --workers 1 2 4 6 8 --calls 24 --speed 60
```

Cenários: `normal`, `queda_lider`, `queda_lider_sem_replica`, `queda_cascata`, `queda_worker`, `worker_lento`, `rede_com_perda`, `particao`, `relogios`. Os resultados ficam em `experimentos/`.

## Detector

Extração de LFCC e uma MLP pequena (`sentinela/detector.py`), treinada com o Free Spoken Digit Dataset contra vozes sintéticas geradas localmente. O modelo treinado está em `models/`. Para treinar de novo: `requirements-dados.txt`, `tools/build_dataset.py` e `tools/train_detector.py`.
