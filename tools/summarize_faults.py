"""
Resume os cenários de falha (Entrega 2) numa tabela: o que foi injetado, o que o sistema fez
e se a chamada saiu inteira e com o veredito certo.

Para cada experimento em experimentos/<cenário>:
  janelas      vereditos recebidos pela central / janelas que o áudio tem
  divergências vereditos diferentes do GABARITO: o mesmo áudio processado numa máquina só, sem
               rede e sem falhas. O risco da janela i só depende das janelas <= i, então um
               sistema que não perde estado tem que reproduzir o gabarito janela a janela.
  troca        tempo entre a central perder o líder e reconectar no novo
  p95          latência do veredito (p95, ms)
  mandato      maior mandato visto (tempestade de eleições apareceria aqui)
  eventos      contagem dos eventos de tratamento de falhas

Saída: terminal + experimentos/resumo_falhas.json
Uso: python tools/summarize_faults.py [--exp experimentos]
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from collections import Counter

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

import soundfile as sf  # noqa: E402

from sentinela.config import Params  # noqa: E402
from sentinela.coordinator import LEVEL_NAME, CallSession  # noqa: E402
from sentinela.detector import Detector, pcm16_to_float  # noqa: E402
from sentinela.replication import ReplicaStore  # noqa: E402

_DET = None

SCENARIOS = ["normal", "queda_lider", "queda_lider_sem_replica", "queda_cascata", "queda_worker",
             "worker_lento", "rede_com_perda", "particao", "relogios"]
EVENTS = ["FALHA_LIDER", "FALHA_WORKER", "QUARENTENA", "PROCESSO_LOCAL", "MENSAGEM_DESCARTADA",
          "FALHA_INJETADA", "LIDER_ANTIGO", "MANDATO_SUPERADO", "ESCRITA_BLOQUEADA", "ESCRITA_RECUSADA",
          "TAREFA_RECUSADA", "ANTI_ENTROPIA", "JANELA_DA_REPLICA", "REPLICACAO_DEGRADADA", "ELEICAO_INICIO"]
LEVEL = {"NORMAL": 0, "SUSPEITA": 1, "ALERTA": 2}


def load(exp_dir: str) -> list[dict]:
    ev = []
    for p in glob.glob(os.path.join(exp_dir, "logs", "*.jsonl")):
        with open(p, encoding="utf-8") as f:
            ev += [json.loads(line) for line in f if line.strip()]
    return ev


def expected_windows(call_path: str, p: Params) -> int:
    info = sf.info(call_path)
    dur = info.frames / info.samplerate
    return int((dur - p.window_s) // p.hop_s) + 1


def reference_levels(call_path: str) -> dict[int, str]:
    """Gabarito: a chamada inteira numa máquina só, na ordem, sem falhas."""
    global _DET
    _DET = _DET or Detector(os.path.join(ROOT, "models", "detector.npz"))
    audio, sr = sf.read(call_path, dtype="int16")
    p = Params()
    s = CallSession("gabarito", sr, p, ReplicaStore())
    chunk, out = int(p.chunk_s * sr), {}
    for seq, i in enumerate(range(0, len(audio) - chunk + 1, chunk)):
        for idx, pcm, _ in s.add_chunk(seq, audio[i:i + chunk].tobytes()):
            prob, speech = _DET.score(pcm16_to_float(pcm), sr)
            _, level, _ = s.update_risk(idx, speech, prob, 0)
            out[idx] = LEVEL_NAME[level]
    return out


def summarize(exp_dir: str) -> dict:
    ev = load(exp_dir)
    with open(os.path.join(exp_dir, "resumo_chamada.json"), encoding="utf-8") as f:
        resumo = json.load(f)
    call_file = resumo["call_id"].rsplit("-", 1)[0] + ".wav"
    expected = expected_windows(os.path.join(ROOT, "calls", call_file), Params())
    ref = reference_levels(os.path.join(ROOT, "calls", call_file))
    got = sorted((e for e in ev if e["event"] == "VEREDITO_RECEBIDO"), key=lambda e: e["win"])
    by_win = {}
    for e in got:
        by_win[e["win"]] = e                     # a última resposta de cada janela vale
    levels = [by_win[w]["level"] for w in sorted(by_win)]
    first_alert = next((i for i, lv in enumerate(levels) if lv == "ALERTA"), None)
    regress = 0 if first_alert is None else sum(LEVEL[lv] < 2 for lv in levels[first_alert:])
    diverg = [w for w in sorted(by_win) if by_win[w]["level"] != ref.get(w)]
    counts = Counter(e["event"] for e in ev)
    terms = [e.get("term", 0) for e in ev if "term" in e and isinstance(e.get("term"), int)]
    fo = [f["reconnected_at"] - f["at"] for f in resumo.get("failovers", []) if f.get("reconnected_at")]
    return {
        "scenario": os.path.basename(exp_dir), "call": call_file,
        "windows": len(by_win), "expected": expected, "final_level": resumo["final_level"],
        "first_alert_s": resumo.get("first_alert_at_s"), "regressions_after_alert": regress,
        "levels": "".join(lv[0] for lv in levels),
        "reference": "".join(ref[w][0] for w in sorted(ref)),
        "divergences": len(diverg), "divergent_windows": diverg,
        "failovers": len(resumo.get("failovers", [])), "failover_s": fo,
        "lat_p50": resumo["latency_ms"]["p50"], "lat_p95": resumo["latency_ms"]["p95"],
        "max_term": max(terms) if terms else 0,
        "events": {k: counts.get(k, 0) for k in EVENTS if counts.get(k, 0)},
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--exp", default=os.path.join(ROOT, "experimentos"))
    a = ap.parse_args()
    rows = [summarize(os.path.join(a.exp, s)) for s in SCENARIOS if os.path.isdir(os.path.join(a.exp, s))]
    for r in rows:
        fo = ", ".join(f"{x:.1f}" for x in r["failover_s"]) or "-"
        print(f"{r['scenario']:<24} janelas {r['windows']:>2}/{r['expected']:<2} final {r['final_level']:<8} "
              f"divergências {r['divergences']:>2}  troca(s) {fo:<10} p95 {r['lat_p95']:7.0f} ms  "
              f"mandato {r['max_term']}")
        print(f"{'':<24} {r['levels']}  (obtido)")
        print(f"{'':<24} {r['reference']}  (gabarito)")
        print(f"{'':<24} {r['events']}")
    path = os.path.join(a.exp, "resumo_falhas.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, ensure_ascii=False)
    print(f"== {path}")


if __name__ == "__main__":
    main()
