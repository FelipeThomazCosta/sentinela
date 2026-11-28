# Sentinela — detecção distribuída de voz sintética em chamadas, em tempo real

Trabalho prático de Computação Distribuída (PUC Minas, 2026.2) — **Felipe Thomaz, Raphael Rezende
e Yuri Martins**. O tema conversa com o TCC *"Detecção de Voz Sintética em Tempo Real como Camada
de Defesa Contra Golpes de Clonagem de Voz"*.

**Relatório final:** [`relatorio/relatorio_final.pdf`](relatorio/relatorio_final.pdf) (template SBC;
fonte em `relatorio/main.tex`).

Uma central telefônica envia o áudio de uma ligação, em tempo real, para um cluster de nós.
O nó **líder** corta o áudio em janelas de 1 s, distribui as janelas entre os outros nós,
cada nó roda o detector de voz sintética e devolve uma probabilidade; o líder agrega o risco
da chamada e devolve à central, a cada meio segundo, um veredito: `NORMAL`, `SUSPEITA` ou `ALERTA`.
O estado de cada chamada é **replicado** nos outros nós: se o líder cair, outro assume a chamada
exatamente de onde ela parou.

```
 central ──AudioChunk (stream)──▶ LÍDER ──WindowTask──▶ nó 1 ┐
 telefônica ◀──Verdict (stream)──  │     ──Replicate──▶ nó 2 ├─ detector LFCC + MLP
                                   │     ◀─WindowResult─ nó 3 ┘  + réplica do estado
                                   ├── Heartbeat / Coordinator  (eleição Bully com mandatos)
                                   ├── GetTime / AdjustTime     (Berkeley)
                                   └── PullState                (anti-entropia do novo líder)
     toda mensagem carrega Header{sender_id, lamport, phys_ts}  (Lamport)
```

## Requisitos implementados

| Requisito do enunciado | Onde está |
|---|---|
| RPC (gRPC) | `proto/sentinela.proto` (6 serviços, streaming bidirecional da chamada) |
| Eleição de líder — **Bully** (+ mandatos como *fencing token*) | `sentinela/election.py`, `sentinela/node.py` |
| Relógios físicos — **Berkeley** | `sentinela/berkeley.py`, relógio simulado em `sentinela/clocks.py` |
| Relógios lógicos — **Lamport** | `sentinela/clocks.py` (`LamportClock`), `Node.header()` / `Node.on_receive()` |
| **Tratamento de falhas** (obrigatório na Entrega 2) | detecção por heartbeat e deadline, reenvio, quarentena (`sentinela/coordinator.py`); reconexão da central (`sentinela/gateway.py`); injeção de perda e partição (`sentinela/faults.py`) |
| **Controle de réplicas** (Entrega 2) | primário-backup com fusão sem conflito e proteção por mandato (`sentinela/replication.py`) |
| **Análise de desempenho** x máquina única (Entrega 2) | `tools/bench.py`, resultados em `experimentos/desempenho/` |

## Instalação

Python 3.10 ou mais novo (testado com 3.13).

```bash
python -m venv .venv
# Linux/Mac:  source .venv/bin/activate        Windows:  .venv\Scripts\activate
pip install -r requirements.txt
python -m unittest -v          # 10 testes: Lamport, relógio físico, janelas, fusão das réplicas
```

O código gRPC gerado já está em `sentinela/pb/`. Se mudar o `.proto`: `python tools/gen_proto.py`.

## Rodando numa máquina só (4 nós)

**Opção A — todos os nós num terminal, com console de falhas** (a usada na apresentação):

```bash
python tools/cluster_local.py --quiet                                  # terminal 1
python -m sentinela.gateway --call calls/chamada_golpe_clone_theo.wav  # terminal 2
```

Comandos no console do terminal 1 (digite e tecle Enter):

| Comando | Efeito |
|---|---|
| `d 4` | derruba o nó 4 (kill, como desligar a máquina) |
| `r 4` | religa o nó 4 |
| `i 4 7` | isola o nó 4 dos outros nós por 7 s (partição; a central ainda o alcança) |
| `p 2 0.2` | o nó 2 perde 20% das mensagens recebidas de outros nós (`p 2 0` desliga) |
| `s` | mostra papel, líder, mandato, relógio e Lamport de cada nó |
| `q` | encerra tudo |

Para ver a diferença sem réplicas: `python tools/cluster_local.py --quiet --replication off`.

**Opção B — um terminal para cada nó** (cada nó mostra seu próprio log):

```bash
python -m sentinela.node --id 1        # terminal 1
python -m sentinela.node --id 2        # terminal 2
python -m sentinela.node --id 3        # terminal 3
python -m sentinela.node --id 4        # terminal 4
python -m sentinela.gateway --call calls/chamada_mista_theo.wav     # terminal 5
python -m sentinela.status --watch     # terminal 6 (opcional): painel do cluster
python -m sentinela.faults --node 4 --isolate 7     # partição do nó 4 por 7 s
python -m sentinela.faults --node 2 --drop 0.2      # nó 2 perde 20% das mensagens
```

Para derrubar um nó: `Ctrl+C` no terminal dele (ou fechar a janela). Para religar: rodar o comando de novo.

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

### Tratamento de falhas e réplicas — 9 cenários automáticos

```bash
python tools/run_scenario.py <cenário>          # sobe o cluster, toca a chamada, injeta a falha
python tools/analyze_logs.py experimentos/<cenário>   # ordem causal: relógio físico x Lamport
python tools/summarize_faults.py                # tabela de todos os cenários x gabarito
```

| Cenário | Falha injetada |
|---|---|
| `normal` | nenhuma (referência) |
| `queda_lider` | líder morto no meio de um golpe já detectado e religado depois |
| `queda_lider_sem_replica` | o mesmo, com réplicas desligadas (para comparar) |
| `queda_cascata` | dois líderes mortos em sequência |
| `queda_worker` | worker morto no meio de uma janela e religado |
| `worker_lento` | worker que estoura o prazo: reenvio + quarentena |
| `rede_com_perda` | 20% das mensagens recebidas pelos nós 1 a 3 descartadas |
| `particao` | líder isolado dos outros nós por 7 s |
| `relogios` | 5 nós com relógios bem dessincronizados (um com +40 s) |

`summarize_faults.py` compara cada veredito recebido pela central com um **gabarito**: o mesmo
áudio processado numa máquina só, sem falhas. Como o risco da janela *i* só depende das janelas
até *i*, um sistema que não perde estado reproduz o gabarito janela a janela. Resultado atual
(`experimentos/resumo_falhas.json`): 0 divergências em todos os cenários com réplicas e 6 sem réplicas.

Cada experimento fica em `experimentos/<cenário>/`: logs JSON de todos os nós, saída da central,
resumo da chamada, `analise.json` e a linha do tempo em ordem de Lamport.

### Desempenho — máquina única x cluster

```bash
python tools/bench.py escala --cost-ms 20 --workers 1 2 4 6 8 --calls 24 --speed 60   # workers como máquinas independentes
python tools/bench.py vazao --cost-ms 20 --workers 1 2 3 4    # todos disputando os mesmos núcleos
python tools/bench.py teto --workers 1 2 3 --calls 12 --speed 60   # custo 0: limite do coordenador
python tools/bench.py replicacao                               # custo da replicação na latência
```

Os números dependem da máquina (o JSON registra quantos núcleos ela tem); os do relatório foram
medidos numa máquina de 2 núcleos. Cada comando leva de 2 a 5 minutos.

### Figuras e relatório

```bash
python tools/make_figures.py             # relatorio/figs/ a partir dos logs e dos JSON
cd relatorio && pdflatex main && bibtex main && pdflatex main && pdflatex main
```

No Overleaf: envie a pasta `relatorio/` inteira (já tem `sbc-template.sty`, `sbc.bst` e `caption2.sty`).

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
proto/sentinela.proto        contrato gRPC (mensagens e serviços)
sentinela/node.py            nó: serviços gRPC, papéis, heartbeat, mandatos, laços de fundo
sentinela/election.py        Bully
sentinela/berkeley.py        Berkeley (líder = time daemon)
sentinela/clocks.py          relógio físico simulado (step/slew) e relógio de Lamport
sentinela/coordinator.py     papel de líder nas chamadas: janelas, despacho, reenvio, agregação
sentinela/replication.py     controle de réplicas: estado replicado, fusão, anti-entropia, fencing
sentinela/faults.py          injeção de falhas (perda de mensagens e partição) por interceptors gRPC
sentinela/gateway.py         central telefônica simulada (cliente)
sentinela/detector.py        detector de voz sintética
sentinela/eventlog.py        log legível + JSON com Lamport, relógio físico e relógio real
sentinela/status.py          painel de estado do cluster
tests/                       testes unitários
tools/                       cenários, análise de logs, resumo das falhas, benchmark, figuras, dataset, treino
experimentos/                evidências geradas pelos cenários e pelo benchmark
relatorio/                   relatório final (SBC): main.tex, referências, figuras e PDF
```
