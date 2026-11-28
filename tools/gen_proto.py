"""Gera o código Python do gRPC a partir de proto/sentinela.proto (funciona em Windows/Linux/Mac).

Uso: python tools/gen_proto.py
"""
import pathlib
import re

from grpc_tools import protoc

root = pathlib.Path(__file__).resolve().parent.parent
out = root / "sentinela" / "pb"
out.mkdir(exist_ok=True)
rc = protoc.main(["protoc", f"-I{root / 'proto'}", f"--python_out={out}", f"--grpc_python_out={out}",
                  str(root / "proto" / "sentinela.proto")])
assert rc == 0, "falha no protoc"
# o gerador usa import absoluto; trocamos por import relativo ao pacote
grpc_file = out / "sentinela_pb2_grpc.py"
grpc_file.write_text(re.sub(r"^import sentinela_pb2 as", "from . import sentinela_pb2 as",
                            grpc_file.read_text(), flags=re.M))
(out / "__init__.py").touch()
print("ok:", out / "sentinela_pb2.py", "e", grpc_file)
