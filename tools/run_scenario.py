"""
Roda um cenário de teste completo e guarda as evidências em experimentos/<cenario>/.

Sobe os nós como processos separados (cada um com seu relógio simulado), espera o
líder ser eleito, transmite uma chamada pela central e injeta falhas nos instantes
definidos (kill = queda abrupta do processo, como se a máquina desligasse).

Cenários (E1 = Entrega 1, E2 = Entrega 2):
  normal                   4 nós, chamada com voz clonada, sem falhas
  queda_lider              o líder (nó 4) cai no meio da chamada e volta depois (Bully: retoma)
  queda_lider_sem_replica  igual, com a replicação desligada (comparação, E2)
  queda_cascata            o líder cai, e o líder seguinte também (E2: réplica em todos os nós)
  queda_worker             um worker (nó 2) cai no meio do processamento de uma janela e volta
  worker_lento             nó 1 responde depois do prazo: reenvio + quarentena
  rede_com_perda           nós 1 a 3 perdem 20% das mensagens que recebem (E2)
  particao                 o líder fica isolado dos outros nós por 7 s; a central segue com ele;
                           ao fim, o mandato resolve quem manda (E2: fencing + anti-entropia)
  relogios                 5 nós com relógios bem dessincronizados, um deles defeituoso (+40 s)

Uso: python tools/run_scenario.py <cenario> [--out experimentos]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

import grpc  # noqa: E402

from sentinela.faults import send_fault  # noqa: E402
from sentinela.pb import sentinela_pb2 as pb  # noqa: E402
from sentinela.pb import sentinela_pb2_grpc as rpc  # noqa: E402

FOUR = {1: {}, 2: {}, 3: {}, 4: {}}
SCENARIOS = {
    "normal": dict(nodes=FOUR, call="chamada_golpe_clone_theo.wav", events=[]),
    "queda_lider": dict(nodes=FOUR, call="chamada_mista_theo.wav",
                        events=[(12.0, "kill", 4), (17.0, "start", 4)]),
    "queda_lider_sem_replica": dict(nodes=FOUR, call="chamada_mista_theo.wav",
                                    events=[(12.0, "kill", 4), (17.0, "start", 4)],
                                    params={"replication_mode": "off"}),
    "queda_cascata": dict(nodes=FOUR, call="chamada_golpe_clone_theo.wav",
                          events=[(6.0, "kill", 4), (13.0, "kill", 3)]),
    "rede_com_perda": dict(nodes={1: {"drop": 0.2}, 2: {"drop": 0.2}, 3: {"drop": 0.2}, 4: {}},
                           call="chamada_golpe_clone_theo.wav", events=[]),
    "particao": dict(nodes=FOUR, call="chamada_golpe_clone_theo.wav",
                     events=[(6.0, "isolate", 4, 7.0)]),
    # nó 2 é uma máquina mais lenta (300 ms por janela): assim ele cai COM janela em andamento
    "queda_worker": dict(nodes={1: {}, 2: {"delay": 300}, 3: {}, 4: {}}, call="chamada_golpe_tts.wav",
                         events=[(5.0, "kill_busy", 2), (12.0, "start", 2)]),
    "worker_lento": dict(nodes={1: {"delay": 2500}, 2: {}, 3: {}, 4: {}},
                         call="chamada_legitima_yweweler.wav", events=[]),
    "relogios": dict(nodes={1: {"offset": 2.0, "drift": 800}, 2: {"offset": 40.0, "drift": -500},
                            3: {"offset": 0.4, "drift": 300}, 4: {"offset": -0.8, "drift": -900},
                            5: {"offset": -2.6, "drift": 150}},
                     call="chamada_golpe_clone_yweweler.wav", events=[], wait_after=22.0,
                     params={"sync_period": 8.0}),   # 1ª sincronização só depois de ~5 s de chamada
}


def node_cmd(nid: int, spec: dict, cluster: str, logs: str) -> list[str]:
    cmd = [sys.executable, "-m", "sentinela.node", "--id", str(nid), "--cluster", cluster, "--log-dir", logs]
    if "offset" in spec:
        cmd += ["--clock-offset", str(spec["offset"])]
    if "drift" in spec:
        cmd += ["--clock-drift-ppm", str(spec["drift"])]
    if "delay" in spec:
        cmd += ["--inject-delay-ms", str(spec["delay"])]
    if "drop" in spec:
        cmd += ["--drop-rate", str(spec["drop"])]
    return cmd


def wait_leader(nodes: dict[int, str], timeout: float = 20.0) -> int:
    end = time.time() + timeout
    while time.time() < end:
        for addr in nodes.values():
            try:
                with grpc.insecure_channel(addr) as ch:
                    info = rpc.ClusterStub(ch).GetLeader(pb.LeaderQuery(header=pb.Header()), timeout=0.3)
                if info.leader_id >= 0:
                    return info.leader_id
            except grpc.RpcError:
                pass
        time.sleep(0.2)
    raise SystemExit("líder não eleito a tempo")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=sorted(SCENARIOS))
    ap.add_argument("--out", default=os.path.join(ROOT, "experimentos"))
    ap.add_argument("--base-port", type=int, default=50100)
    a = ap.parse_args()
    sc = SCENARIOS[a.scenario]
    out = os.path.join(a.out, a.scenario)
    shutil.rmtree(out, ignore_errors=True)
    logs = os.path.join(out, "logs")
    os.makedirs(logs)

    nodes = {nid: f"127.0.0.1:{a.base_port + nid}" for nid in sc["nodes"]}
    cluster = os.path.join(out, "cluster.json")
    with open(cluster, "w", encoding="utf-8") as f:
        json.dump({"nodes": {str(k): v for k, v in nodes.items()}, "params": sc.get("params", {})}, f, indent=2)

    env = dict(os.environ, PYTHONPATH=ROOT, PYTHONUNBUFFERED="1", PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    procs: dict[int, subprocess.Popen] = {}

    def start(nid):
        stdout = open(os.path.join(out, f"node{nid}.out"), "a", encoding="utf-8")
        procs[nid] = subprocess.Popen(node_cmd(nid, sc["nodes"][nid], cluster, logs), cwd=ROOT, env=env,
                                      stdout=stdout, stderr=subprocess.STDOUT)

    print(f"== cenário {a.scenario}: subindo nós {sorted(nodes)}")
    for nid in sorted(nodes):
        start(nid)
    leader = wait_leader(nodes)
    time.sleep(sc.get("settle", 2.0))       # deixa a eleição de partida terminar
    print(f"== líder inicial: nó {leader}; iniciando chamada {sc['call']}")

    gw_out = open(os.path.join(out, "central.txt"), "w", encoding="utf-8")
    gw = subprocess.Popen([sys.executable, "-m", "sentinela.gateway", "--cluster", cluster,
                           "--call", os.path.join(ROOT, "calls", sc["call"]), "--log-dir", logs,
                           "--summary-out", os.path.join(out, "resumo_chamada.json")],
                          cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                          encoding="utf-8", errors="replace")

    def pump():
        for line in gw.stdout:
            sys.stdout.write(line)
            gw_out.write(line)
    t = threading.Thread(target=pump, daemon=True)
    t.start()

    t0 = time.time()
    for ev in sc["events"]:
        at, action, nid = ev[:3]
        time.sleep(max(0.0, t0 + at - time.time()))
        if action == "isolate":
            print(f"\n>>> [{time.time() - t0:.1f} s] ISOLANDO o nó {nid} dos outros nós por {ev[3]:.0f} s\n",
                  flush=True)
            send_fault(nodes[nid], isolate_seconds=ev[3])
            continue
        if action == "kill_busy":
            # espera o nó receber uma janela e o derruba enquanto ele a processa
            path = os.path.join(out, f"node{nid}.out")
            seen = open(path, encoding="utf-8").read().count("TAREFA_RECEBIDA")
            while open(path, encoding="utf-8").read().count("TAREFA_RECEBIDA") == seen:
                time.sleep(0.01)
            action = "kill"
        if action == "kill":
            print(f"\n>>> [{time.time() - t0:.1f} s] DERRUBANDO o nó {nid} (kill)\n", flush=True)
            procs[nid].kill()
        else:
            print(f"\n>>> [{at:.1f} s] RELIGANDO o nó {nid}\n", flush=True)
            start(nid)
    gw.wait()
    t.join()
    time.sleep(sc.get("wait_after", 3.0))
    for p in procs.values():
        if p.poll() is None:
            p.terminate()
    for p in procs.values():
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
    print(f"== evidências em {out}")


if __name__ == "__main__":
    main()
