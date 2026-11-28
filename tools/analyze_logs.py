"""
Junta os logs de todos os nós de um experimento e verifica a ORDEM CAUSAL dos eventos.

Para cada mensagem trocada (envio -> recebimento) checamos se o evento de envio
aparece ANTES do recebimento quando os eventos são ordenados por:
  - relógio físico de cada nó (phys)  -> pode violar causalidade se os relógios divergem
  - relógio de Lamport               -> nunca viola (garantia do algoritmo: a -> b  =>  L(a) < L(b))
Usamos o relógio real do SO como "gabarito" (válido porque todos rodaram na mesma máquina).

Pares causais verificados (mesma chamada e janela):
  DESPACHO (líder)          -> TAREFA_RECEBIDA (worker)
  RESULTADO_ENVIADO (worker)-> RESULTADO (líder)
  VEREDITO (líder)          -> VEREDITO_RECEBIDO (central)

Também mede o atraso líder->worker (dispatch -> início no worker), que usa relógios de
DUAS máquinas: antes da 1ª rodada de Berkeley ele sai absurdo (até negativo).

Saídas: resumo no terminal + <exp>/analise.json + <exp>/linha_do_tempo_lamport.txt

Uso: python tools/analyze_logs.py experimentos/relogios
"""
from __future__ import annotations

import glob
import json
import os
import sys
from collections import defaultdict


def load(exp: str) -> list[dict]:
    events = []
    for path in glob.glob(os.path.join(exp, "logs", "*.jsonl")):
        with open(path, encoding="utf-8") as f:
            events += [json.loads(line) for line in f if line.strip()]
    return events


def main() -> None:
    exp = sys.argv[1] if len(sys.argv) > 1 else "experimentos/relogios"
    ev = load(exp)
    by = defaultdict(list)
    for e in ev:
        by[e["event"]].append(e)

    # um nó está "sincronizado" no instante t se, desde que (re)iniciou, já recebeu um ajuste
    # de Berkeley (ou, se for o líder, já executou uma rodada). A central (nó 0) não participa.
    marks = defaultdict(list)
    for e in by["NO_INICIADO"]:
        marks[e["node"]].append((e["real"], False))
    for e in by["RELOGIO_AJUSTADO"] + by["BERKELEY_RODADA"]:
        marks[e["node"]].append((e["real"], True))
    for m in marks.values():
        m.sort()

    def synced(node: int, t: float) -> bool:
        state = False
        for when, ok in marks.get(node, []):
            if when > t:
                break
            state = ok
        return state

    pairs = []
    recv_task = {(e["call"], e["win"], e["attempt"], e["node"]): e for e in by["TAREFA_RECEBIDA"]}
    for d in by["DESPACHO"]:
        r = recv_task.get((d["call"], d["win"], d["attempt"], d["worker"]))
        if r:
            pairs.append(("DESPACHO -> TAREFA_RECEBIDA", d, r))
    recv_res = {(e["call"], e["win"], e["worker"], e["node"]): e for e in by["RESULTADO"]}
    sent_res = defaultdict(list)
    for s in by["RESULTADO_ENVIADO"]:
        sent_res[(s["call"], s["win"], s["node"])].append(s)
    for (call, win, worker, leader), r in recv_res.items():
        cands = [s for s in sent_res[(call, win, worker)] if s["real"] <= r["real"]]
        if cands:
            pairs.append(("RESULTADO_ENVIADO -> RESULTADO", max(cands, key=lambda s: s["real"]), r))
    verdicts = {(e["call"], e["win"], e["node"]): e for e in by["VEREDITO"]}
    for g in by["VEREDITO_RECEBIDO"]:
        v = verdicts.get((g["call"], g["win"], g["leader"]))
        if v:
            pairs.append(("VEREDITO -> VEREDITO_RECEBIDO", v, g))

    def phase(a, b) -> str:
        if a["node"] == 0 or b["node"] == 0:
            return "com_central_nao_sincronizada"
        both = synced(a["node"], a["real"]) and synced(b["node"], b["real"])
        return "nos_sincronizados" if both else "nos_ainda_nao_sincronizados"

    stats = {}
    for ph in ("nos_ainda_nao_sincronizados", "nos_sincronizados", "com_central_nao_sincronizada"):
        sel = [(k, a, b) for k, a, b in pairs if phase(a, b) == ph]
        stats[ph] = {
            "pares": len(sel),
            "violacoes_relogio_fisico": sum(a["phys"] > b["phys"] for _, a, b in sel),
            "violacoes_lamport": sum(a["lamport"] >= b["lamport"] for _, a, b in sel),
            "violacoes_relogio_real": sum(a["real"] > b["real"] for _, a, b in sel),
        }

    # atraso líder -> worker calculado com relógios de máquinas diferentes
    # classificado pelo instante em que o worker COMEÇOU a tarefa (é quando o relógio dele foi lido)
    task_start = {(e["call"], e["win"], e["node"]): e["real"] for e in by["TAREFA_RECEBIDA"]}
    net = []
    for e in by["VEREDITO"]:
        if "net_ms" not in e or e["worker"] == e["node"]:
            continue
        t = task_start.get((e["call"], e["win"], e["worker"]), e["real"])
        net.append((synced(e["node"], t) and synced(e["worker"], t), e["net_ms"]))
    before = [v for ok, v in net if not ok]
    after = [v for ok, v in net if ok]
    summ = lambda xs: {"n": len(xs), "min_ms": min(xs), "max_ms": max(xs)} if xs else None

    report = {"eventos": len(ev), "pares_causais": len(pairs), "causalidade": stats,
              "atraso_lider_worker_ms": {"nos_ainda_nao_sincronizados": summ(before),
                                         "nos_sincronizados": summ(after)}}
    with open(os.path.join(exp, "analise.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    # linha do tempo de UMA janela em ordem total de Lamport (empate: id do nó)
    if by["DESPACHO"]:
        d0 = sorted(by["DESPACHO"], key=lambda e: e["real"])[len(by["DESPACHO"]) // 3]
        key = (d0["call"], d0["win"])
        chain = [e for e in ev if (e.get("call"), e.get("win")) == key]
        chain.sort(key=lambda e: (e["lamport"], e["node"]))
        with open(os.path.join(exp, "linha_do_tempo_lamport.txt"), "w", encoding="utf-8") as f:
            f.write(f"{'Lamport':>7}  {'nó':>3}  {'evento':<18} {'relógio físico do nó':>22}\n")
            for e in chain:
                f.write(f"{e['lamport']:>7}  {e['node']:>3}  {e['event']:<18} {e['phys']:>22.3f}\n")

    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
