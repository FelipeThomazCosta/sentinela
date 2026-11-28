"""
Gera as figuras do relatório a partir dos logs reais dos experimentos.

  relatorio/figs/fig_relogios.pdf  (a) dispersão dos relógios por rodada de Berkeley
                                   (b) atraso líder->worker medido com relógios de máquinas diferentes
  relatorio/figs/fig_failover.pdf  latência ponta a ponta por janela durante a queda e a volta do líder

Uso: python tools/make_figures.py [--exp experimentos] [--out relatorio/figs]
"""
from __future__ import annotations

import argparse
import glob
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, INK, MUTED, GRID = "#2a78d6", "#eb6834", "#0b0b0b", "#52514e", "#e4e3df"
plt.rcParams.update({
    "font.family": "serif", "font.size": 8.5, "axes.titlesize": 9, "axes.labelsize": 8.5,
    "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.spines.top": False,
    "axes.spines.right": False, "legend.frameon": False, "pdf.fonttype": 42,
})


def load(exp_dir: str) -> list[dict]:
    ev = []
    for p in glob.glob(os.path.join(exp_dir, "logs", "*.jsonl")):
        with open(p, encoding="utf-8") as f:
            ev += [json.loads(line) for line in f if line.strip()]
    return ev


def fig_relogios(exp: str, out: str) -> None:
    ev = load(os.path.join(exp, "relogios"))
    rounds = sorted((e for e in ev if e["event"] == "BERKELEY_RODADA"), key=lambda e: e["round"])
    central = [e for e in ev if e["event"] == "CHAMADA_INICIO" and e["node"] == 0]
    t0 = central[0]["real"] if central else min(e["real"] for e in ev)
    verdicts = sorted((e for e in ev if e["event"] == "VEREDITO" and e["worker"] != e["node"]),
                      key=lambda e: e["real"])

    fig, (a, b) = plt.subplots(1, 2, figsize=(6.3, 2.25), constrained_layout=True)
    xs = [r["round"] for r in rounds]
    ys = [max(r["spread"] * 1000, 1e-3) for r in rounds]
    a.plot(xs, ys, color=BLUE, lw=2, marker="o", ms=4.5, zorder=3)
    a.set_yscale("log")
    a.set_xlabel("rodada de Berkeley")
    a.set_ylabel("dispersão antes do ajuste (ms)")
    a.set_title("(a) Dispersão (mais adiantado − mais atrasado)", loc="left")
    a.annotate(f"{ys[0] / 1000:.1f} s\n(nó 2 com +40 s)", (xs[0], ys[0]), xytext=(8, -18),
               textcoords="offset points", fontsize=7.5, color=INK)
    a.annotate(f"≈{sum(ys[1:]) / max(len(ys) - 1, 1):.0f} ms (deriva entre rodadas)", (xs[-1], ys[-1]),
               xytext=(-112, 14), textcoords="offset points", fontsize=7.5, color=INK)
    a.set_xticks(xs)

    first_sync = rounds[0]["real"] - t0
    tx = [e["real"] - t0 for e in verdicts]
    ty = [max(abs(e["net_ms"]), 0.05) for e in verdicts]
    pre = [(x, y) for x, y in zip(tx, ty) if x < first_sync]
    post = [(x, y) for x, y in zip(tx, ty) if x >= first_sync]
    if pre:
        b.scatter(*zip(*pre), s=16, color=ORANGE, zorder=3, label="antes da 1ª sincronização")
    if post:
        b.scatter(*zip(*post), s=16, color=BLUE, zorder=3, marker="s", label="depois")
    b.axvline(first_sync, color=MUTED, lw=1, ls="--")
    b.text(first_sync + 0.3, 2e4, "1ª rodada", fontsize=7.5, color=MUTED)
    b.set_yscale("log")
    b.set_xlabel("tempo de chamada (s)")
    b.set_ylabel("|atraso líder→worker| (ms)")
    b.set_title("(b) Medida com relógios de dois nós", loc="left")
    b.legend(loc="center right", fontsize=7.5, handletextpad=0.3)
    fig.savefig(os.path.join(out, "fig_relogios.pdf"))
    fig.savefig(os.path.join(out, "fig_relogios.png"), dpi=200)
    plt.close(fig)


def fig_failover(exp: str, out: str) -> None:
    d = os.path.join(exp, "queda_lider")
    ev = load(d)
    summary = json.load(open(os.path.join(d, "resumo_chamada.json"), encoding="utf-8"))
    recv = sorted((e for e in ev if e["event"] == "VEREDITO_RECEBIDO"), key=lambda e: e["win"])
    hop = 0.5
    leaders = list(dict.fromkeys(e["leader"] for e in recv))     # ordem de aparição
    fig, ax = plt.subplots(figsize=(6.3, 2.1), constrained_layout=True)
    for fo in summary["failovers"]:
        ax.axvspan(fo["at"], fo.get("reconnected_at", fo["at"]), color=ORANGE, alpha=0.15, lw=0)
    styles = {leaders[0]: (BLUE, "o"), **({leaders[1]: (ORANGE, "s")} if len(leaders) > 1 else {})}
    for L in leaders:
        pts = [(e["win"] * hop + 1.0, e["latency_ms"]) for e in recv if e["leader"] == L]
        c, m = styles.get(L, (MUTED, "^"))
        ax.scatter(*zip(*pts), s=14, color=c, marker=m, zorder=3, label=f"veredito agregado pelo líder {L}")
    ax.set_yscale("log")
    ax.set_xlabel("instante da conversa em que a janela termina (s)")
    ax.set_ylabel("latência ponta a ponta (ms)")
    for fo in summary["failovers"]:
        new = fo.get("new_leader")
        text = (f"nó {new} volta e retoma (Bully)" if new is not None and new > fo["old_leader"]
                else f"líder {fo['old_leader']} cai")
        ax.annotate(text, (fo["at"], 1.5), fontsize=7.5, color=INK, xytext=(3, 0), textcoords="offset points")
    ax.set_ylim(1, 1e4)
    ax.legend(loc="center left", fontsize=7.5, ncol=1)
    fig.savefig(os.path.join(out, "fig_failover.pdf"))
    fig.savefig(os.path.join(out, "fig_failover.png"), dpi=200)
    plt.close(fig)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--exp", default="experimentos")
    ap.add_argument("--out", default=os.path.join("relatorio", "figs"))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    fig_relogios(a.exp, a.out)
    fig_failover(a.exp, a.out)
    print("figuras em", a.out)


if __name__ == "__main__":
    main()
