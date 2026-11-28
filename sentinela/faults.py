"""
Injeção de falhas de comunicação (Entrega 2), usada nos testes e na demonstração.

Dois tipos de falha, ligados em tempo de execução pelo serviço gRPC `Fault`
(ou por `--drop-rate` ao iniciar o nó):

  perda de mensagens  cada RPC que outro nó faz a este nó é descartada com
                      probabilidade p (o chamador recebe UNAVAILABLE, como numa rede
                      que perde pacotes);
  partição de rede    por N segundos o nó fica isolado dos OUTROS NÓS: nada do que ele
                      envia chega, nada do que eles enviam chega. A central telefônica
                      continua falando com ele (partição só entre os nós do cluster).

A injeção é feita por interceptadores gRPC, sem mudar uma linha dos algoritmos: eles
enxergam exatamente o mesmo erro que veriam numa rede de verdade.

Uso pelo terminal (para a demonstração):
  python -m sentinela.faults --node 4 --isolate 6      # isola o nó 4 por 6 s
  python -m sentinela.faults --node 2 --drop 0.2       # nó 2 passa a perder 20% das mensagens
  python -m sentinela.faults --node 2 --drop 0         # volta ao normal
"""
from __future__ import annotations

import argparse
import random
import threading
import time

import grpc

from .pb import sentinela_pb2 as pb
from .pb import sentinela_pb2_grpc as rpc

# Métodos que a central (ou o painel de status) chama. Na partição, só o tráfego ENTRE
# os nós é cortado; estes continuam passando.
CLIENT_FACING = {
    "/sentinela.CallAnalysis/StreamCall",
    "/sentinela.Cluster/GetLeader",
    "/sentinela.Cluster/GetStatus",
}
STREAMING = {"/sentinela.CallAnalysis/StreamCall"}
CONTROL_PREFIX = "/sentinela.Fault/"


class FaultInjector:
    def __init__(self, drop_rate: float = 0.0, seed: int | None = None):
        self._lock = threading.Lock()
        self.drop_rate = drop_rate
        self._isolated_until = 0.0
        self._rng = random.Random(seed)
        self.dropped = 0
        self.on_drop = None          # callback(método, motivo): o nó registra no log

    # ------------------------------------------------------------------ estado
    def set_drop_rate(self, p: float) -> None:
        with self._lock:
            self.drop_rate = max(0.0, min(1.0, p))

    def isolate(self, seconds: float) -> None:
        with self._lock:
            self._isolated_until = time.perf_counter() + seconds

    def isolated(self) -> bool:
        return time.perf_counter() < self._isolated_until

    def should_drop_incoming(self, method: str) -> str | None:
        """Motivo para descartar uma RPC recebida (None = deixa passar)."""
        if method.startswith(CONTROL_PREFIX) or method in CLIENT_FACING:
            return None
        reason = None
        if self.isolated():
            reason = "partição de rede (injetada)"
        else:
            with self._lock:
                if self.drop_rate and self._rng.random() < self.drop_rate:
                    self.dropped += 1
                    reason = "mensagem perdida (injetada)"
        if reason and self.on_drop:
            self.on_drop(method, reason)
        return reason


class InjectedRpcError(grpc.RpcError):
    """Erro com a mesma cara de um UNAVAILABLE real do gRPC."""

    def __init__(self, details: str):
        super().__init__(details)
        self._details = details

    def code(self):
        return grpc.StatusCode.UNAVAILABLE

    def details(self):
        return self._details


class FaultServerInterceptor(grpc.ServerInterceptor):
    def __init__(self, injector: FaultInjector):
        self.inj = injector

    def intercept_service(self, continuation, handler_call_details):
        reason = self.inj.should_drop_incoming(handler_call_details.method)
        if reason is None:
            return continuation(handler_call_details)

        def abort(_request, context):
            context.abort(grpc.StatusCode.UNAVAILABLE, reason)

        if handler_call_details.method in STREAMING:
            return grpc.stream_stream_rpc_method_handler(lambda it, ctx: abort(None, ctx))
        return grpc.unary_unary_rpc_method_handler(abort)


class FaultClientInterceptor(grpc.UnaryUnaryClientInterceptor):
    """Lado de quem envia: durante a partição, nada sai deste nó para os outros nós."""

    def __init__(self, injector: FaultInjector):
        self.inj = injector

    def intercept_unary_unary(self, continuation, client_call_details, request):
        if self.inj.isolated():
            raise InjectedRpcError("partição de rede (injetada)")
        return continuation(client_call_details, request)


class FaultService(rpc.FaultServicer):
    def __init__(self, node):
        self.n = node

    def Inject(self, req, ctx):
        n = self.n
        L = n.on_receive(req.header)
        if req.isolate_seconds > 0:
            n.faults.isolate(req.isolate_seconds)
            n.log.event("FALHA_INJETADA", f"partição: isolado dos outros nós por {req.isolate_seconds:.1f} s",
                        lamport=L, fault="isolate", seconds=req.isolate_seconds)
        if req.drop_rate >= 0 and abs(req.drop_rate - n.faults.drop_rate) > 1e-9:
            n.faults.set_drop_rate(req.drop_rate)
            n.log.event("FALHA_INJETADA", f"perda de mensagens: {req.drop_rate:.0%}",
                        lamport=L, fault="drop", rate=req.drop_rate)
        return pb.Ack(header=n.header())


def send_fault(address: str, drop_rate: float = -1.0, isolate_seconds: float = 0.0) -> None:
    with grpc.insecure_channel(address) as ch:
        rpc.FaultStub(ch).Inject(pb.FaultCmd(header=pb.Header(), drop_rate=drop_rate,
                                             isolate_seconds=isolate_seconds), timeout=2.0)


def main() -> None:
    from .config import ClusterConfig
    ap = argparse.ArgumentParser(description="Injeta falhas de rede num nó do Sentinela")
    ap.add_argument("--cluster", default="cluster.json")
    ap.add_argument("--node", type=int, required=True)
    ap.add_argument("--drop", type=float, default=-1.0, help="fração de mensagens perdidas (0 a 1)")
    ap.add_argument("--isolate", type=float, default=0.0, help="segundos de partição de rede")
    a = ap.parse_args()
    cfg = ClusterConfig.load(a.cluster)
    send_fault(cfg.nodes[a.node], a.drop, a.isolate)
    print(f"ok: nó {a.node}" + (f" isolado por {a.isolate} s" if a.isolate > 0 else "")
          + (f"; perda de mensagens {a.drop:.0%}" if a.drop >= 0 else ""))


if __name__ == "__main__":
    main()
