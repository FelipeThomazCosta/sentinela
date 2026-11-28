# Sentinela — detecção distribuída de voz sintética em chamadas, em tempo real

Trabalho prático de Computação Distribuída (PUC Minas, 2026.2). O tema conversa com o TCC
*"Detecção de Voz Sintética em Tempo Real como Camada de Defesa Contra Golpes de Clonagem de Voz"*.

Uma central telefônica envia o áudio de uma ligação, em tempo real, para um cluster de nós.
O nó **líder** corta o áudio em janelas de 1 s, distribui as janelas entre os outros nós,
cada nó roda o detector de voz sintética e devolve uma probabilidade; o líder agrega o risco
da chamada e devolve à central, a cada meio segundo, um veredito: `NORMAL`, `SUSPEITA` ou `ALERTA`.

```
 central ──AudioChunk (stream)──▶ LÍDER ──WindowTask──▶ nó 1 ┐
 telefônica ◀──Verdict (stream)──  │     ──WindowTask──▶ nó 2 ├─ detector LFCC + MLP
                                   │     ◀─WindowResult─ nó 3 ┘
                                   ├── Heartbeat / Coordinator  (eleição Bully)
                                   └── GetTime / AdjustTime     (Berkeley)
     toda mensagem carrega Header{sender_id, lamport, phys_ts}  (Lamport)
```

## Requisitos da Entrega 1 implementados

| Requisito do enunciado | Onde está |
|---|---|
| RPC (gRPC) | `proto/sentinela.proto` (4 serviços, streaming bidirecional da chamada) |
| Eleição de líder — **Bully** | `sentinela/election.py`, transições em `sentinela/node.py` |
| Sincronização de relógios físicos — **Berkeley** | `sentinela/berkeley.py`, relógio simulado em `sentinela/clocks.py` |
| Sincronização de relógios lógicos — **Lamport** | `sentinela/clocks.py` (`LamportClock`), `Node.header()` / `Node.on_receive()` |
| Tratamento de falhas de comunicação | deadlines + reenvio de janela + quarentena em `sentinela/coordinator.py`; reconexão da central em `sentinela/gateway.py` |

## Instalação

Python 3.10 ou mais novo.

```bash
python -m venv .venv
# Linux/Mac:  source .venv/bin/activate        Windows:  .venv\Scripts\activate
pip install -r requirements.txt
python -m unittest -v          # 6 testes rápidos (Lamport, relógio físico, janelas)
```

O código gRPC gerado já está em `sentinela/pb/`. Se mudar o `.proto`: `python tools/gen_proto.py`.

## Rodando numa máquina só (4 nós)

**Opção A — um terminal para cada nó** (melhor para a apresentação: cada nó mostra seu log):

```bash
python -m sentinela.node --id 1        # terminal 1
python -m sentinela.node --id 2        # terminal 2
python -m sentinela.node --id 3        # terminal 3
python -m sentinela.node --id 4        # terminal 4
python -m sentinela.gateway --call calls/chamada_mista_theo.wav     # terminal 5
python -m sentinela.status --watch     # terminal 6 (opcional): papel, líder, relógio, Lamport de cada nó
```

Para derrubar um nó: `Ctrl+C` no terminal dele (ou fechar a janela). Para religar: rodar o comando de novo.

**Opção B — todos os nós num terminal, com console de falhas:**

```bash
python tools/cluster_local.py --quiet   # comandos: d 4 (derruba o nó 4), r 4 (religa), s (estado), q (sai)
python -m sentinela.gateway --call calls/chamada_golpe_clone_theo.wav      # outro terminal
```

Chamadas de exemplo em `calls/` (8 kHz, telefonia): `chamada_legitima_*` (voz humana),
`chamada_golpe_*` (voz sintética: clone por vocoder, Griffin-Lim e TTS) e
`chamada_mista_theo.wav` (10 s de voz humana e depois o clone da mesma pessoa).

## Rodando em várias máquinas (rede local)

1. Copie `cluster_lan.example.json` para `cluster_lan.json` e ponha o IP de cada máquina.
2. Em cada máquina: `python -m sentinela.node --id <N> --cluster cluster_lan.json`
3. Em qualquer máquina: `python -m sentinela.gateway --cluster cluster_lan.json --call calls/chamada_mista_theo.wav`
4. Libere a porta 50051 no firewall (Windows: "Permitir aplicativo" para o Python).

Os relógios simulados continuam valendo em máquinas diferentes: cada nó começa com um
deslocamento sorteado em ±3 s e uma deriva em ±800 ppm (mude com `--clock-offset`,
`--clock-drift-ppm` ou desligue com `--no-clock-skew`).

## Experimentos reproduzíveis (evidências do relatório)

```bash
python tools/run_scenario.py normal         # sem falhas
python tools/run_scenario.py queda_lider    # líder cai aos 7 s e volta aos 15 s
python tools/run_scenario.py queda_worker   # worker cai no meio de uma janela e volta
python tools/run_scenario.py worker_lento   # worker estoura o prazo: reenvio + quarentena
python tools/run_scenario.py relogios       # 5 nós, relógios bem dessincronizados (um com +40 s)
python tools/analyze_logs.py experimentos/relogios   # ordem causal: relógio físico x Lamport
python tools/make_figures.py                         # figuras em relatorio/figs/
```

Cada experimento fica em `experimentos/<cenario>/`: logs JSON de todos os nós, saída da central,
resumo da chamada e `analise.json`.

## Detector (ponte com o TCC)

`sentinela/detector.py`: VAD por energia → LFCC (60 filtros lineares, 40 coeficientes + deltas)
→ média e desvio na janela (240 valores) → MLP 240→32→1. Só usa numpy/scipy; ~1 ms por janela.

Treinado com o Free Spoken Digit Dataset (voz humana, 6 locutores) contra três ataques gerados
localmente (vocoder WORLD com mudança de pitch, Griffin-Lim e TTS espeak-ng), tudo passado por
um canal telefônico simulado (G.711 µ-law + ruído). Avaliação com **locutores e vozes que o modelo
nunca viu** (`models/detector_report.json`): EER de 24% por janela e de 16% por chamada. É um
*baseline* para exercitar o sistema distribuído; o modelo do TCC entra no lugar implementando
a mesma interface `score(pcm, sr) -> (P(sintética), tem_fala)`.

Para regerar: `pip install -r requirements-dados.txt`, depois
`git clone --depth 1 https://github.com/Jakobovski/free-spoken-digit-dataset data/fsdd`,
`python tools/build_dataset.py` e `python tools/train_detector.py`.

## Estrutura

```
proto/sentinela.proto      contrato gRPC (mensagens e serviços)
sentinela/node.py          nó: serviços gRPC, papéis, heartbeat, laços de fundo
sentinela/election.py      Bully
sentinela/berkeley.py      Berkeley (líder = time daemon)
sentinela/clocks.py        relógio físico simulado (step/slew) e relógio de Lamport
sentinela/coordinator.py   papel de líder nas chamadas: janelas, despacho, reenvio, agregação
sentinela/gateway.py       central telefônica simulada (cliente)
sentinela/detector.py      detector de voz sintética
sentinela/eventlog.py      log legível + JSON com Lamport, relógio físico e relógio real
sentinela/status.py        painel de estado do cluster
tools/                     cenários, análise de logs, figuras, dataset, treino, gerador do proto
experimentos/              evidências geradas pelos cenários
relatorio/                 modelo SBC do relatório + figuras
```
