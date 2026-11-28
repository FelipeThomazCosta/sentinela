"""
Sobe todos os nós do cluster.json NESTA máquina, num único terminal, com um
console para derrubar/religar nós durante a demonstração.

Comandos (digite e tecle Enter):
  d 4   -> derruba o nó 4 (kill: queda abrupta, como desligar a máquina)
  r 4   -> religa o nó 4
  s     -> mostra o estado do cluster
  q     -> encerra tudo

Uso: python tools/cluster_local.py [--cluster cluster.json] [--quiet]
Em outro terminal: python -m sentinela.gateway --call calls/chamada_mista_theo.wav
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import threading

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

from sentinela.config import ClusterConfig  # noqa: E402
from sentinela.status import snapshot  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cluster", default=os.path.join(ROOT, "cluster.json"))
    ap.add_argument("--log-dir", default=os.path.join(ROOT, "logs"))
    ap.add_argument("--quiet", action="store_true", help="esconde os eventos de cada janela")
    a = ap.parse_args()
    cfg = ClusterConfig.load(a.cluster)
    env = dict(os.environ, PYTHONPATH=ROOT, PYTHONUNBUFFERED="1", PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    procs: dict[int, subprocess.Popen] = {}

    def start(nid: int) -> None:
        cmd = [sys.executable, "-m", "sentinela.node", "--id", str(nid), "--cluster", a.cluster,
               "--log-dir", a.log_dir] + (["--quiet"] if a.quiet else [])
        p = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                             encoding="utf-8", errors="replace")
        procs[nid] = p
        threading.Thread(target=lambda: [sys.stdout.write(line) for line in p.stdout], daemon=True).start()

    for nid in sorted(cfg.nodes):
        start(nid)
    print("console: d <id> = derrubar | r <id> = religar | s = estado | q = sair", flush=True)
    try:
        for line in sys.stdin:
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "q":
                break
            if parts[0] == "s":
                print("\n".join(snapshot(cfg)), flush=True)
            elif parts[0] in ("d", "r") and len(parts) == 2 and parts[1].isdigit() and int(parts[1]) in cfg.nodes:
                nid = int(parts[1])
                if parts[0] == "d" and procs[nid].poll() is None:
                    procs[nid].kill()
                    print(f">>> nó {nid} DERRUBADO", flush=True)
                elif parts[0] == "r" and procs[nid].poll() is not None:
                    start(nid)
                    print(f">>> nó {nid} RELIGADO", flush=True)
            else:
                print("comando inválido", flush=True)
    except KeyboardInterrupt:
        pass
    for p in procs.values():
        if p.poll() is None:
            p.terminate()


if __name__ == "__main__":
    main()
