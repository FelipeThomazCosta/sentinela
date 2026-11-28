"""
Sobe todos os nós do cluster.json NESTA máquina, num único terminal, com um
console para derrubar/religar nós durante a demonstração.

Comandos (digite e tecle Enter):
  d 4       -> derruba o nó 4 (kill: queda abrupta, como desligar a máquina)
  r 4       -> religa o nó 4
  i 4 7     -> isola o nó 4 dos outros nós por 7 s (partição de rede; a central ainda o alcança)
  p 2 0.2   -> o nó 2 passa a perder 20% das mensagens que recebe de outros nós (p 2 0 desliga)
  s         -> mostra o estado do cluster
  q         -> encerra tudo

Uso: python tools/cluster_local.py [--cluster cluster.json] [--quiet] [--replication off]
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
from sentinela.faults import send_fault  # noqa: E402
from sentinela.status import snapshot  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cluster", default=os.path.join(ROOT, "cluster.json"))
    ap.add_argument("--log-dir", default=os.path.join(ROOT, "logs"))
    ap.add_argument("--quiet", action="store_true", help="esconde os eventos de cada janela")
    ap.add_argument("--replication", choices=["sync", "async", "off"], default=None,
                    help="modo de replicação (padrão: o do cluster.json, sync)")
    a = ap.parse_args()
    cfg = ClusterConfig.load(a.cluster)
    env = dict(os.environ, PYTHONPATH=ROOT, PYTHONUNBUFFERED="1", PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    procs: dict[int, subprocess.Popen] = {}

    def start(nid: int) -> None:
        cmd = [sys.executable, "-m", "sentinela.node", "--id", str(nid), "--cluster", a.cluster,
               "--log-dir", a.log_dir] + (["--quiet"] if a.quiet else []) \
            + (["--replication", a.replication] if a.replication else [])
        p = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                             encoding="utf-8", errors="replace")
        procs[nid] = p
        threading.Thread(target=lambda: [sys.stdout.write(line) for line in p.stdout], daemon=True).start()

    for nid in sorted(cfg.nodes):
        start(nid)
    print("console: d <id> = derrubar | r <id> = religar | i <id> <s> = isolar | p <id> <fração> = perda"
          " | s = estado | q = sair", flush=True)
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
            elif parts[0] in ("i", "p") and len(parts) == 3 and parts[1].isdigit() and int(parts[1]) in cfg.nodes:
                nid, val = int(parts[1]), float(parts[2].replace(",", "."))
                try:
                    if parts[0] == "i":
                        send_fault(cfg.nodes[nid], isolate_seconds=val)
                        print(f">>> nó {nid} ISOLADO dos outros nós por {val:g} s", flush=True)
                    else:
                        send_fault(cfg.nodes[nid], drop_rate=val)
                        print(f">>> nó {nid} perdendo {val:.0%} das mensagens", flush=True)
                except Exception as e:  # noqa: BLE001
                    print(f"falha ao enviar o comando ao nó {nid}: {e}", flush=True)
            else:
                print("comando inválido", flush=True)
    except KeyboardInterrupt:
        pass
    for p in procs.values():
        if p.poll() is None:
            p.terminate()


if __name__ == "__main__":
    main()
