"""
Treina o detector baseline (MLP 240 -> 32 -> 1) com as features geradas por build_dataset.py
e exporta os pesos em .npz para os nós (inferência só com numpy).

Métricas no conjunto de TESTE (locutores e vozes que o modelo nunca viu):
  - EER (Equal Error Rate): métrica padrão do ASVspoof
  - taxa de acerto por tipo de ataque, no limiar escolhido
  - desempenho POR CHAMADA: média do score das janelas de cada chamada
    (é o que o líder faz ao agregar as janelas que voltam dos workers)

Uso: python tools/train_detector.py --data data/features.npz --out models/detector.npz
"""
from __future__ import annotations

import argparse
import json
import os

import numpy as np
from sklearn.metrics import roc_curve
from sklearn.neural_network import MLPClassifier


def eer(y: np.ndarray, s: np.ndarray) -> tuple[float, float]:
    fpr, tpr, thr = roc_curve(y, s)
    fnr = 1 - tpr
    i = int(np.nanargmin(np.abs(fnr - fpr)))
    return float((fpr[i] + fnr[i]) / 2), float(thr[i])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/features.npz")
    ap.add_argument("--out", default="models/detector.npz")
    a = ap.parse_args()
    d = np.load(a.data)
    X, y, attack, split = d["X"], d["y"], d["attack"], d["split"]
    tr, te = split == "train", split == "test"

    mean, std = X[tr].mean(0), X[tr].std(0) + 1e-6
    Z = (X - mean) / std
    clf = MLPClassifier(hidden_layer_sizes=(32,), alpha=1e-2, max_iter=400,
                        early_stopping=True, random_state=0)
    clf.fit(Z[tr], y[tr])

    s_tr = clf.predict_proba(Z[tr])[:, 1]
    _, thr = eer(y[tr], s_tr)          # limiar escolhido SÓ com dados de treino
    s_te = clf.predict_proba(Z[te])[:, 1]
    eer_te, _ = eer(y[te], s_te)

    report = {"windows_train": int(tr.sum()), "windows_test": int(te.sum()),
              "threshold": thr, "eer_test_all": eer_te, "per_attack": {}}
    bona = te & (attack == "bonafide")
    report["per_attack"]["bonafide"] = {"accuracy": float((s_te[attack[te] == "bonafide"] < thr).mean()),
                                        "n": int(bona.sum())}
    for atk in ("world", "gl", "tts"):
        m = te & (attack == atk)
        ys = np.r_[y[bona], y[m]]
        ss = np.r_[clf.predict_proba(Z[bona])[:, 1], clf.predict_proba(Z[m])[:, 1]]
        report["per_attack"][atk] = {"accuracy": float((clf.predict_proba(Z[m])[:, 1] >= thr).mean()),
                                     "eer_vs_bonafide": eer(ys, ss)[0], "n": int(m.sum())}

    # nível de chamada: média das janelas (igual à agregação do líder)
    calls = d["call"][te]
    uniq = np.unique(calls)
    call_score = np.array([s_te[calls == c].mean() for c in uniq])
    call_y = np.array([y[te][calls == c][0] for c in uniq])
    call_att = np.array([attack[te][calls == c][0] for c in uniq])
    report["call_level"] = {"n_calls": int(len(uniq)), "eer": eer(call_y, call_score)[0], "mean_score": {
        k: float(call_score[call_att == k].mean()) for k in ("bonafide", "world", "gl", "tts")}}

    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    np.savez(a.out, mean=mean, std=std, W1=clf.coefs_[0], b1=clf.intercepts_[0],
             W2=clf.coefs_[1][:, 0], b2=clf.intercepts_[1][0], threshold=thr)
    with open(os.path.splitext(a.out)[0] + "_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
