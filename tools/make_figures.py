"""
Gera as figuras do relatório a partir dos logs reais dos experimentos.

  relatorio/figs/fig_relogios.pdf    (a) dispersão dos relógios por rodada de Berkeley
                                     (b) atraso líder->worker medido com relógios de máquinas diferentes
  relatorio/figs/fig_replicas.pdf    nível devolvido à central em cada janela quando o líder cai,
                                     com e sem controle de réplicas (Entrega 2)
  relatorio/figs/fig_desempenho.pdf  vazão: máquina única x cluster, com workers emulando máquinas
                                     independentes e com todos nos mesmos núcleos (Entrega 2)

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
from matplotlib import font_manager  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402

BLUE, ORANGE, INK, MUTED, GRID = "#2a78d6", "#eb6834", "#0b0b0b", "#52514e", "#e4e3df"
LEVEL_COLOR = {"NORMAL": "#c9c8c2", "SUSPEITA": "#eda100", "ALERTA": "#e34948"}
# mesma família tipográfica do texto do relatório (Times, pelo template SBC): TeX Gyre Termes
for _f in glob.glob("/usr/share/texmf/fonts/opentype/public/tex-gyre/texgyretermes-*.otf"):
    font_manager.fontManager.addfont(_f)
plt.rcParams.update({
    "font.family": "serif", "font.serif": ["TeX Gyre Termes", "Times New Roman", "Nimbus Roman", "DejaVu Serif"], "font.size": 8.5, "axes.titlesize": 9, "axes.labelsize": 8.5,
    "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.spines.top": False,
    "axes.spines.right": False, "legend.frameon": False, "pdf.fonttype": 3,
})


def load(exp_dir: str) -> list[dict]:
    ev = []
    for p in glob.glob(os.path.join(exp_dir, "logs", "*.jsonl")):
        with open(p, encoding="utf-8") as f:
            ev += [json.loads(line) for line in f if line.strip()]
    return ev


def save(fig, out: str, name: str) -> None:
    fig.savefig(os.path.join(out, f"{name}.pdf"))
    plt.close(fig)


def br(x: float, nd: int = 1) -> str:
    return f"{x:.{nd}f}".replace(".", ",")


# ---------------------------------------------------------------------------- Entrega 1
def fig_relogios(exp: str, out: str) -> None:
    ev = load(os.path.join(exp, "relogios"))
    rounds = sorted((e for e in ev if e["event"] == "BERKELEY_RODADA"), key=lambda e: e["round"])
    central = [e for e in ev if e["event"] == "CHAMADA_INICIO" and e["node"] == 0]
    t0 = central[0]["real"] if central else min(e["real"] for e in ev)
    verdicts = sorted((e for e in ev if e["event"] == "VEREDITO" and e["worker"] != e["node"]),
                      key=lambda e: e["real"])

    fig, (a, b) = plt.subplots(1, 2, figsize=(6.3, 2.0), constrained_layout=True)
    xs = [r["round"] for r in rounds]
    ys = [max(r["spread"] * 1000, 1e-3) for r in rounds]
    a.plot(xs, ys, color=BLUE, lw=2, marker="o", ms=4.5, zorder=3)
    a.set_yscale("log")
    a.set_xlabel("rodada de Berkeley")
    a.set_ylabel("dispersão (ms)")
    a.set_title("(a) Dispersão antes de cada rodada", loc="left")
    a.annotate(f"{br(ys[0] / 1000)} s\n(nó 2 com +40 s)", (xs[0], ys[0]), xytext=(8, -18),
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
    b.set_ylabel("|atraso| (ms)")
    b.set_title("(b) Atraso líder→worker por janela", loc="left")
    b.legend(loc="center right", fontsize=7.5, handletextpad=0.3)
    save(fig, out, "fig_relogios")


# ---------------------------------------------------------------------------- Entrega 2
def fig_replicas(exp: str, out: str) -> None:
    runs = [("queda_lider", "com réplicas"), ("queda_lider_sem_replica", "sem réplicas")]
    fig, axes = plt.subplots(2, 1, figsize=(6.3, 1.45), sharex=True, constrained_layout=True)
    hop = 0.5
    for ax, (name, label) in zip(axes, runs):
        d = os.path.join(exp, name)
        ev = [e for e in load(d) if e["event"] == "VEREDITO_RECEBIDO"]
        summ = json.load(open(os.path.join(d, "resumo_chamada.json"), encoding="utf-8"))
        rows = sorted(ev, key=lambda e: e["win"])
        for e in rows:
            t = e["win"] * hop + 1.0
            ax.add_patch(plt.Rectangle((t - hop, 0), hop * 0.92, 1, color=LEVEL_COLOR[e["level"]], lw=0))
        # quem agregou cada trecho
        seg, start = None, None
        for e in rows + [None]:
            lead = None if e is None else e["leader"]
            if lead != seg:
                if seg is not None:
                    ax.text((start + prev) / 2 - hop / 2, 0.5, f"líder {seg}", ha="center", va="center",
                            fontsize=7, color=INK)
                seg, start = lead, (None if e is None else e["win"] * hop + 1.0)
            if e is not None:
                prev = e["win"] * hop + 1.0
        fo = summ["failovers"][0]
        ax.axvline(fo["at"], color=INK, lw=1, ls="--")
        ax.set_ylim(0, 1)
        ax.set_yticks([])
        ax.set_ylabel(label, rotation=0, ha="right", va="center", fontsize=8)
        ax.grid(False)
        for sp in ("left", "top", "right"):
            ax.spines[sp].set_visible(False)
    axes[0].text(summ["failovers"][0]["at"] + 0.1, 1.08, "líder 4 cai", fontsize=7.5, color=INK,
                 transform=axes[0].get_xaxis_transform())
    axes[-1].set_xlabel("instante da conversa em que a janela termina (s)")
    axes[-1].set_xlim(0.4, max(e["win"] for e in ev) * hop + 1.1)
    fig.legend(handles=[Patch(color=c, label=k) for k, c in LEVEL_COLOR.items()], loc="outside upper right",
               ncol=3, fontsize=7.5, handlelength=1.2)
    save(fig, out, "fig_replicas")


def fig_desempenho(exp: str, out: str) -> None:
    """(a) workers como máquinas independentes (custo do modelo = espera, 1 inferência por vez);
    (b) mesmo custo gasto em CPU, todos os processos nos 2 núcleos desta máquina."""
    d = os.path.join(exp, "desempenho")
    panels = [("escala", "(a) Workers em máquinas independentes"),
              ("vazao", "(b) Todos nos mesmos 2 núcleos")]
    fig, axes = plt.subplots(1, 2, figsize=(6.3, 1.9), constrained_layout=True)
    for ax, (name, title) in zip(axes, panels):
        path = os.path.join(d, f"{name}.json")
        if not os.path.exists(path):
            ax.set_visible(False)
            continue
        res = json.load(open(path, encoding="utf-8"))
        loc = [r for r in res["rows"] if r["workers"] == 0]
        clu = [r for r in res["rows"] if r["workers"] > 0]
        xs = [r["workers"] for r in clu]
        ys = [r["throughput"] for r in clu]
        top = max(ys + [r["throughput"] for r in loc])
        if name == "escala":
            ax.plot([0.8, xs[-1]], [ys[0] * 0.8, ys[0] * xs[-1]], color=MUTED, lw=1, ls=(0, (4, 3)), zorder=2)
            ax.text(xs[-1] * 0.58, ys[0] * xs[-1] * 0.6, "ideal (linear)", fontsize=7, color=MUTED, rotation=0)
            top = max(top, ys[0] * xs[-1])
        for r in loc:
            ax.axhline(r["throughput"], color=MUTED, lw=1, ls=":", zorder=2)
            lbl = "máquina única, 1 processo" if r["procs"] == 1 else f"máquina única, {r['procs']} processos"
            above = r["procs"] != 1                 # 1 processo abaixo da linha, 2 acima: não se sobrepõem
            ax.text(xs[-1] + 0.3, r["throughput"] + (top * 0.025 if above else -top * 0.03),
                    f"{lbl}: {r['throughput']:.0f}", ha="right", va="bottom" if above else "top",
                    fontsize=7, color=MUTED)
        for r in clu:
            reps = r.get("throughput_reps") or []
            if len(reps) > 1:
                ax.plot([r["workers"]] * 2, [min(reps), max(reps)], color=BLUE, lw=1, zorder=3)
        ax.plot(xs, ys, color=BLUE, lw=2, marker="o", ms=4.5, zorder=4, label="cluster")
        best = max(range(len(ys)), key=lambda i: ys[i])
        for i in {best, len(ys) - 1, 0}:
            ax.annotate(f"{ys[i]:.0f}", (xs[i], ys[i]), xytext=(0, 5), textcoords="offset points",
                        ha="center", fontsize=7, color=INK)
        ax.set_xticks(xs)
        ax.set_xlim(0.6, xs[-1] + 0.4)
        ax.set_ylim(0, top * 1.12)
        ax.set_xlabel("workers no cluster (+1 líder)")
        ax.set_ylabel("janelas analisadas/s")
        ax.set_title(title, loc="left")
        ax.text(0.02, 0.97, "cluster", transform=ax.transAxes, fontsize=7.5, color=BLUE, va="top")
    save(fig, out, "fig_desempenho")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--exp", default="experimentos")
    ap.add_argument("--out", default=os.path.join("relatorio", "figs"))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    fig_relogios(a.exp, a.out)
    fig_replicas(a.exp, a.out)
    fig_desempenho(a.exp, a.out)
    print("figuras em", a.out)


if __name__ == "__main__":
    main()
